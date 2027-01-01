use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

static TEST_ENV_ISOLATION_ACTIVE: AtomicBool = AtomicBool::new(false);

pub fn enable_test_env_isolation() {
    TEST_ENV_ISOLATION_ACTIVE.store(true, Ordering::SeqCst);
}

pub fn is_test_env_isolation_active() -> bool {
    cfg!(test) || TEST_ENV_ISOLATION_ACTIVE.load(Ordering::SeqCst)
}

/// Strip ALL inherited `PEERSWARM_*` environment variables (preserving only `PEERSWARM_TEST_TMUX_*`
/// for tmux test isolation compatibility) and mark process-wide test env isolation active.
///
/// # Safety
/// `libc::unsetenv` mutates the process `environ` table and is NOT thread-safe. Callers MUST
/// invoke this single-threaded before `main()` (e.g., via `.init_array` on Linux or
/// `__DATA,__mod_init_func` on macOS) before the Rust test harness spawns any worker threads so
/// no test can inherit `PEERSWARM_STATE_DIR` / `PEERSWARM_ROOT` / `PEERSWARM_CACHES` /
/// `PEERSWARM_HOST_ROLE` from a parent durable job (Item #72 / #765). Integration tests compile
/// against the non-`cfg(test)` library and therefore fail closed at compile time on targets
/// without a supported pre-`main` constructor; library unit tests still run with `cfg!(test)`
/// path-confinement active on all targets.
pub unsafe fn strip_inherited_peerswarm_env_vars() {
    #[cfg(unix)]
    unsafe {
        extern "C" {
            static environ: *const *const libc::c_char;
        }
        let mut to_unset: Vec<std::ffi::CString> = Vec::new();
        let mut ptr = environ;
        if !ptr.is_null() {
            while !(*ptr).is_null() {
                let cstr = std::ffi::CStr::from_ptr(*ptr);
                let bytes = cstr.to_bytes();
                if let Some(eq_pos) = bytes.iter().position(|&b| b == b'=') {
                    let key = &bytes[..eq_pos];
                    if key.starts_with(b"PEERSWARM_") && !key.starts_with(b"PEERSWARM_TEST_TMUX_") {
                        if let Ok(ckey) = std::ffi::CString::new(key) {
                            to_unset.push(ckey);
                        }
                    }
                }
                ptr = ptr.add(1);
            }
        }
        for key in to_unset {
            libc::unsetenv(key.as_ptr());
        }
    }
    enable_test_env_isolation();
}

/// Resolve a path component-by-component, chasing symlinks (including DANGLING symlinks!) up to
/// a bounded hop count so symlinked `state/work` or `peerswarm.db` pointing outside a private
/// test temp directory are always caught before opening or creating any file (Item #72 / Review #172).
fn resolve_path_following_dangling_symlinks(path: &Path) -> Result<PathBuf> {
    use std::collections::VecDeque;
    use std::path::Component;

    let mut cur = if path.is_absolute() {
        PathBuf::new()
    } else {
        std::env::current_dir().context("failed reading current_dir for test path resolution")?
    };

    // Track `(component, from_symlink)` so `..` in the RAW input path is rejected immediately
    // (including through a non-existent folder + `..`), while `..` inside a symlink target is
    // resolved relative to the symlink's parent so we compute the true escaped target path.
    let mut queue: VecDeque<(std::ffi::OsString, bool, bool)> = VecDeque::new();
    for comp in path.components() {
        match comp {
            Component::RootDir => queue.push_back((std::ffi::OsString::from("/"), false, true)),
            Component::CurDir => {}
            Component::ParentDir => {
                bail!(
                    "refusing test path '{}': parent-traversal ('..') is forbidden under test isolation (Item #72)",
                    path.display()
                );
            }
            Component::Normal(s) => queue.push_back((s.to_os_string(), false, false)),
            Component::Prefix(p) => queue.push_back((p.as_os_str().to_os_string(), false, true)),
        }
    }

    let mut hops = 0usize;
    while let Some((part, from_symlink, is_root)) = queue.pop_front() {
        if is_root {
            cur = PathBuf::from(&part);
            continue;
        }
        if part == ".." {
            if !from_symlink {
                bail!(
                    "refusing test path '{}': parent-traversal ('..') is forbidden under test isolation (Item #72)",
                    path.display()
                );
            }
            cur.pop();
            continue;
        }
        if part == "." || part.is_empty() {
            continue;
        }

        let next = cur.join(&part);
        match std::fs::symlink_metadata(&next) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                cur = next;
            }
            Err(e) => {
                bail!(
                    "failed inspecting path component '{}' while validating '{}': {e}",
                    next.display(),
                    path.display()
                );
            }
            Ok(meta) if meta.file_type().is_symlink() => {
                hops += 1;
                if hops > 32 {
                    bail!(
                        "symlink loop detected at '{}' while validating '{}'",
                        next.display(),
                        path.display()
                    );
                }
                let target = std::fs::read_link(&next).with_context(|| {
                    format!("failed reading symlink '{}'", next.display())
                })?;
                let mut target_parts: Vec<(std::ffi::OsString, bool, bool)> = Vec::new();
                for tc in target.components() {
                    match tc {
                        Component::RootDir => {
                            target_parts.push((std::ffi::OsString::from("/"), true, true));
                        }
                        Component::CurDir => {}
                        Component::ParentDir => {
                            target_parts.push((std::ffi::OsString::from(".."), true, false));
                        }
                        Component::Normal(s) => {
                            target_parts.push((s.to_os_string(), true, false));
                        }
                        Component::Prefix(p) => {
                            target_parts.push((p.as_os_str().to_os_string(), true, true));
                        }
                    }
                }
                for item in target_parts.into_iter().rev() {
                    queue.push_front(item);
                }
            }
            Ok(_) => {
                cur = next;
            }
        }
    }

    Ok(cur)
}

/// Locate the unique verified private test root directory containing `path` (after rejecting `..`
/// components and resolving both existing and dangling symlinks).
///
/// Review #178 `[I1]`:
/// - Never trusts an arbitrary inherited `TMPDIR` outside canonical `/tmp` or `/var/tmp`, and
///   never accepts `TMPDIR` itself as a private test root.
/// - Accepts ONLY an owned (`uid == geteuid()`), non-symlink, non-world-writable directory strictly
///   beneath the most-specific valid temp base that is EITHER:
///   1. an explicit private `0700` directory, OR
///   2. a direct child `tempfile::TempDir` root (`.tmp<6+ alnum>`, since `tempfile` 3.x uses
///      `DirBuilder` default umask permissions).
fn verified_private_test_root(path: &Path) -> Result<(PathBuf, PathBuf)> {
    let resolved = resolve_path_following_dangling_symlinks(path)?;

    let mut std_bases: Vec<PathBuf> = Vec::new();
    for fixed in ["/tmp", "/var/tmp"] {
        if let Ok(c) = Path::new(fixed).canonicalize() {
            if !std_bases.iter().any(|b| *b == c) {
                std_bases.push(c);
            }
        }
    }

    // If `TMPDIR` resolves strictly inside canonical `/tmp` or `/var/tmp`, treat it as a parent
    // container (not a private test root itself) so sibling `TempDir`s created under a shared
    // `TMPDIR` still receive distinct private test roots!
    let mut candidate_bases: Vec<PathBuf> = std_bases.clone();
    if let Ok(env_tmp) = std::env::temp_dir().canonicalize() {
        if std_bases.iter().any(|b| env_tmp.starts_with(b) && env_tmp != *b)
            && !candidate_bases.iter().any(|b| *b == env_tmp)
        {
            candidate_bases.push(env_tmp);
        }
    }
    // Check most-specific base first (e.g. `/tmp/gate-dir` before `/tmp`).
    candidate_bases.sort_by(|a, b| b.as_os_str().len().cmp(&a.as_os_str().len()));

    #[cfg(unix)]
    let my_uid = unsafe { libc::geteuid() };

    for base in &candidate_bases {
        if !resolved.starts_with(base) {
            continue;
        }
        if resolved == *base {
            // Review #182 `[N1]`: Unconditionally refuse `path == base` (including
            // `path == std::env::temp_dir()`) rather than falling through to a less-specific base!
            break;
        }
        let Ok(rel) = resolved.strip_prefix(base) else {
            break;
        };
        let mut cur = base.clone();
        for (depth, comp) in rel.components().enumerate() {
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
                if meta.uid() == my_uid && (mode & 0o002) == 0 {
                    let is_private_0700 = mode == 0o700;
                    let is_direct_tempfile_root = depth == 0
                        && cur
                            .file_name()
                            .and_then(|n| n.to_str())
                            .map(|name| {
                                name.starts_with(".tmp")
                                    && name.len() >= 10
                                    && name[4..].bytes().all(|b| b.is_ascii_alphanumeric())
                            })
                            .unwrap_or(false);
                    if is_private_0700 || is_direct_tempfile_root {
                        return Ok((resolved, cur));
                    }
                }
            }
            #[cfg(not(unix))]
            {
                let _ = depth;
                return Ok((resolved, cur));
            }
        }
        // Only evaluate against the most-specific matching temp base so a shared `0700` `TMPDIR`
        // cannot be mistaken for a per-test private root.
        break;
    }

    bail!(
        "refusing to open test DB/path '{}' (resolved to '{}') outside a temporary test directory; \
         live repository/state_dir access is forbidden during tests (Item #72)",
        path.display(),
        resolved.display()
    )
}

/// Defense-in-depth guard (`G1` / Item #72 / Review #172 / Review #178 `[I2]`): when running under
/// tests (`cfg!(test)` or after `enable_test_env_isolation()`), reject `..` components, resolve
/// symlinks (including dangling symlinks!) along `db_path`, and refuse any path outside a verified
/// owned `0700` temporary test directory (e.g., a live repository's `peerswarm.state/work/peerswarm.db`).
pub fn ensure_test_db_path_is_isolated(db_path: &Path) -> Result<()> {
    if !is_test_env_isolation_active() {
        return Ok(());
    }
    let _ = verified_private_test_root(db_path)?;
    Ok(())
}

/// Validate `repo_root`, `state_dir`, `work_dir`, and `db_path` together under test isolation
/// (Item #72 / Review #172 / Review #178 `[I1]`).
///
/// Requires all four resolved paths (following existing and dangling symlinks, with `..` rejected)
/// to stay strictly confined under the SAME verified private `0700` test root (`repo_root`'s
/// private root), AND requires `work_dir` to remain inside `state_dir` and `db_path` to remain
/// inside `work_dir` — rejecting cross-root escapes even between two separate temp directories!
pub fn ensure_test_workspace_paths_isolated(
    repo_root: &Path,
    state_dir: &Path,
    work_dir: &Path,
    db_path: &Path,
) -> Result<()> {
    if !is_test_env_isolation_active() {
        return Ok(());
    }
    let (_resolved_repo, repo_test_root) = verified_private_test_root(repo_root)?;
    let (resolved_state, state_test_root) = verified_private_test_root(state_dir)?;
    let (resolved_work, work_test_root) = verified_private_test_root(work_dir)?;
    let (resolved_db, db_test_root) = verified_private_test_root(db_path)?;

    if state_test_root != repo_test_root || !resolved_state.starts_with(&repo_test_root) {
        bail!(
            "refusing test state_dir '{}' (resolved to '{}', private root '{}') escaping workspace \
             private test root '{}' (Item #72)",
            state_dir.display(),
            resolved_state.display(),
            state_test_root.display(),
            repo_test_root.display()
        );
    }
    if work_test_root != repo_test_root || !resolved_work.starts_with(&resolved_state) {
        bail!(
            "refusing test work_dir '{}' (resolved to '{}', private root '{}') escaping state_dir \
             '{}' / workspace private test root '{}' (Item #72)",
            work_dir.display(),
            resolved_work.display(),
            work_test_root.display(),
            resolved_state.display(),
            repo_test_root.display()
        );
    }
    if db_test_root != repo_test_root || !resolved_db.starts_with(&resolved_work) {
        bail!(
            "refusing test db_path '{}' (resolved to '{}', private root '{}') escaping work_dir \
             '{}' / workspace private test root '{}' (Item #72)",
            db_path.display(),
            resolved_db.display(),
            db_test_root.display(),
            resolved_work.display(),
            repo_test_root.display()
        );
    }
    Ok(())
}

pub const CONFIG_FILENAME: &str = "peerswarm.toml";
pub const HOST_CONFIG_FILENAME: &str = "host.toml";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HostRole {
    Coordinator,
    Worker,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SwarmConfig {
    /// Optional coordinator hostname (short name or FQDN). When configured in tracked
    /// `peerswarm.toml`, any host whose short hostname does not match automatically runs
    /// in host-local worker mode without creating a local `peerswarm.db`.
    #[serde(default)]
    pub coordinator_host: Option<String>,
}

/// Optional untracked host-local override stored at `<state_dir>/host.toml`.
/// Never committed to git so remote checkouts stay git-clean.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostLocalConfig {
    #[serde(default)]
    pub host_role: Option<String>,
    /// Optional canonical cluster host name for this machine (useful when the OS hostname
    /// differs from the SSH/resource name, e.g. WSL2 `oliver` -> `maxq`).
    #[serde(default)]
    pub host_name: Option<String>,
    #[serde(default)]
    pub coordinator_host: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub project: ProjectConfig,
    #[serde(default)]
    pub swarm: SwarmConfig,
    #[serde(default)]
    pub tmux: TmuxConfig,
    #[serde(default)]
    pub health: HealthConfig,
    #[serde(default)]
    pub watchdog: WatchdogConfig,
    #[serde(default)]
    pub alerts: AlertsConfig,
    #[serde(default)]
    pub budget: BudgetConfig,
    #[serde(default)]
    pub dashboard: DashboardConfig,
    #[serde(default)]
    pub terminal: TerminalConfig,
    #[serde(default)]
    pub telemetry: TelemetryConfig,
    #[serde(default)]
    pub summarizer: SummarizerConfig,
    #[serde(default)]
    pub questions: QuestionsConfig,
    #[serde(default)]
    pub ocr: OcrConfig,
    #[serde(default)]
    pub github: GithubConfig,
    #[serde(default)]
    pub worktrees: WorktreeConfig,
    #[serde(default)]
    pub caches: CacheConfig,
    #[serde(default)]
    pub gc: GcConfig,
    #[serde(default)]
    pub peers: BTreeMap<String, PeerConfig>,
    #[serde(default)]
    pub resources: ResourcesConfig,
    #[serde(default)]
    pub colab: ColabConfig,
    #[serde(default)]
    pub remote_hosts: Vec<RemoteHostConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectConfig {
    pub name: String,
    #[serde(default = "default_integration_branch")]
    pub integration_branch: String,
    #[serde(default = "default_state_dir")]
    pub state_dir: String,
    pub master: String,
    #[serde(default)]
    pub coordinator_host: Option<String>,
}

fn default_integration_branch() -> String {
    "main".to_string()
}

fn default_state_dir() -> String {
    "peerswarm.state".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TmuxConfig {
    /// "windows" = single session with one window per peer; "sessions" = one session per peer
    #[serde(default = "default_tmux_layout")]
    pub layout: String,
    /// Session name (for "windows") or prefix (for "sessions")
    #[serde(default)]
    pub session_name: Option<String>,
    #[serde(default = "default_true")]
    pub remain_on_exit: bool,
    /// Delay in ms after launching CLI before sending post_start_commands
    #[serde(default = "default_post_start_delay_ms")]
    pub post_start_delay_ms: u64,
    /// Fixed tmux window width (columns) locked with `window-size manual` on coordinator panes
    /// so screen readers and `/usage` probes stay deterministic across reboots/attaches (0 disables).
    #[serde(default = "default_tmux_window_width")]
    pub window_width: u16,
    /// Fixed tmux window height (rows) locked with `window-size manual` on coordinator panes (0 disables).
    #[serde(default = "default_tmux_window_height")]
    pub window_height: u16,
}

impl TmuxConfig {
    /// Returns `Some((width, height))` when fixed coordinator tmux window sizing is enabled.
    pub fn fixed_window_size(&self) -> Option<(u16, u16)> {
        if self.window_width > 0 && self.window_height > 0 {
            Some((self.window_width, self.window_height))
        } else {
            None
        }
    }
}

impl Default for TmuxConfig {
    fn default() -> Self {
        Self {
            layout: default_tmux_layout(),
            session_name: None,
            remain_on_exit: true,
            post_start_delay_ms: default_post_start_delay_ms(),
            window_width: default_tmux_window_width(),
            window_height: default_tmux_window_height(),
        }
    }
}

fn default_tmux_layout() -> String {
    "windows".to_string()
}

fn default_true() -> bool {
    true
}

fn default_post_start_delay_ms() -> u64 {
    4500
}

fn default_tmux_window_width() -> u16 {
    80
}

fn default_tmux_window_height() -> u16 {
    50
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthConfig {
    /// Minimum seconds between automated idle tmux nudges to the same peer
    #[serde(default = "default_nudge_cooldown_secs")]
    pub nudge_cooldown_secs: u64,
    /// Unacked inbox depth above which circuit breaker trips to stop hammering
    #[serde(default = "default_max_unacked_depth")]
    pub max_unacked_depth: i64,
    /// Oldest unacked message age (seconds) before flagging peer stalled/degraded
    #[serde(default = "default_max_unacked_age_secs")]
    pub max_unacked_age_secs: i64,
    /// Auto-nudge idle peer via tmux when mail arrives and no waiter PID is active
    #[serde(default = "default_true")]
    pub auto_nudge_on_mail: bool,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            nudge_cooldown_secs: default_nudge_cooldown_secs(),
            max_unacked_depth: default_max_unacked_depth(),
            max_unacked_age_secs: default_max_unacked_age_secs(),
            auto_nudge_on_mail: true,
        }
    }
}

fn default_nudge_cooldown_secs() -> u64 {
    120
}

fn default_max_unacked_depth() -> i64 {
    8
}

fn default_max_unacked_age_secs() -> i64 {
    1800
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchdogConfig {
    /// Automatically restart a peer whose tmux pane exits unexpectedly while desired_state == 'running'
    #[serde(default = "default_true")]
    pub auto_restart: bool,
    /// Maximum automatic restarts allowed within `restart_window_secs` before halting crash-looping peer
    #[serde(default = "default_max_restarts_per_window")]
    pub max_restarts_per_window: u32,
    /// Rolling crash-loop detection window in seconds
    #[serde(default = "default_restart_window_secs")]
    pub restart_window_secs: u64,
    /// Base backoff seconds before auto-restarting a crashed peer (doubles on consecutive crashes)
    #[serde(default = "default_base_backoff_secs")]
    pub base_backoff_secs: u64,
    /// Seconds to wait for a newly launched/restarted CLI pane to reach idle before sending kickoff prompt
    #[serde(default = "default_ready_timeout_secs")]
    pub ready_timeout_secs: u64,
    /// Emit an operator notice when an active coordinator session file reaches this size in MiB (0 = disable)
    #[serde(default = "default_session_rotate_warn_mb")]
    pub session_rotate_warn_mb: u64,
    /// Emit an operator notice when an active coordinator session reaches this age in days (0 = disable)
    #[serde(default = "default_session_rotate_warn_days")]
    pub session_rotate_warn_days: u64,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            auto_restart: true,
            max_restarts_per_window: default_max_restarts_per_window(),
            restart_window_secs: default_restart_window_secs(),
            base_backoff_secs: default_base_backoff_secs(),
            ready_timeout_secs: default_ready_timeout_secs(),
            session_rotate_warn_mb: default_session_rotate_warn_mb(),
            session_rotate_warn_days: default_session_rotate_warn_days(),
        }
    }
}

fn default_max_restarts_per_window() -> u32 {
    4
}
fn default_restart_window_secs() -> u64 {
    900
}
fn default_base_backoff_secs() -> u64 {
    15
}
fn default_ready_timeout_secs() -> u64 {
    25
}
fn default_session_rotate_warn_mb() -> u64 {
    250
}
fn default_session_rotate_warn_days() -> u64 {
    7
}

/// Item #153. None of these can turn off the first alert for an approval prompt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertsConfig {
    #[serde(default)]
    pub storage: crate::storage::StorageConfig,
    /// Remind the operator about an open approval prompt until it's seen or gone
    #[serde(default = "default_true")]
    pub reminders: bool,
    /// Send a coordinator's whole visible screen, with secrets removed, with its summary once it stops changing. The
    /// model says what it shows. It never picks keys. On by default. Needs the summarizer and its tested route. When
    /// it's off, there are no new checks and the alerts ignore saved rows
    #[serde(default = "default_true")]
    pub screen_check: bool,
    /// Let `peerswarm server-watch` run. It does nothing until it's started, usually by its own service
    #[serde(default = "default_true")]
    pub server_watch: bool,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self { storage: Default::default(), reminders: true, screen_check: true, server_watch: true }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BudgetConfig {
    /// Target remaining % to arrive at when each weekly reset occurs (default 5.0).
    /// Drives BOTH predictive scaling throttling (when projected end-of-cycle remaining < target_reserve_pct)
    /// and auto-scheduling surplus pokes (when projected remaining > target_reserve_pct + pacing_poke_min_surplus_pct).
    #[serde(default = "default_target_reserve_pct")]
    pub target_reserve_pct: f64,
    /// Fallback MODERATE threshold when reset horizon is unknown (default 10.0; when reset times are known,
    /// predictive burn-down against `target_reserve_pct` governs scaling throttle instead of a fixed cutoff).
    #[serde(default = "default_moderate_below_pct")]
    pub moderate_below_pct: f64,
    /// Hard CONSERVE floor when a vendor's LAST usable account drops to or below this % remaining (default 5.0)
    #[serde(default = "default_conserve_below_pct")]
    pub conserve_below_pct: f64,
    /// Trigger automatic account failover (if another account is available) at or below this % remaining
    #[serde(default = "default_failover_below_pct")]
    pub failover_below_pct: f64,
    /// Automatically switch accounts when a multi-account peer runs out (waiting for idle unless exhausted)
    #[serde(default = "default_true")]
    pub auto_failover: bool,
    /// Cooldown seconds before trying to failover back to an account recently proven exhausted
    #[serde(default = "default_failover_cooldown_secs")]
    pub failover_cooldown_secs: u64,
    /// How often (in seconds) to briefly spawn an isolated ephemeral CLI to refresh each standby/secondary
    /// account's quota, reset time, and credits without leaving it running (default 21600 = 6h; 0 disables).
    #[serde(default = "default_standby_probe_interval_secs")]
    pub standby_probe_interval_secs: u64,
    /// When a standby (inactive) account resets to ~100% weekly quota (or reports a missing/floating
    /// unstarted weekly reset timer), automatically send one minimal dummy prompt via its isolated
    /// CLI so the provider starts its next reset timer immediately instead of wasting window time.
    #[serde(default = "default_true")]
    pub prime_standby_on_reset: bool,
    /// Suggested WIP target per coordinator peer when budgets and hardware queues are clear
    #[serde(default = "default_max_wip_per_peer")]
    pub max_concurrent_wip_per_peer: usize,
    /// Pending merge queue depth above which advisor recommends draining merges before starting overlapping branches
    #[serde(default = "default_max_pending_merges")]
    pub max_pending_merges_before_throttle: usize,
    /// Queued hardware/gate resource ticket depth above which advisor warns to pause spawning GPU/gate-bound tasks
    #[serde(default = "default_max_queued_hw")]
    pub max_queued_hw_before_throttle: usize,
    /// Minimum settle/cooldown minutes between automatic pacing-surplus scheduling pokes (0 = disabled; recommended 30).
    /// When enabled, `peerswarm serve` sends one compact scheduling-poke digest to the peer with the largest pacing
    /// surplus so it can batch-assign/reassign 1-2 items per surplus peer and then let burn rates settle.
    #[serde(default)]
    pub pacing_poke_cooldown_mins: u64,
    /// Minimum projected excess % above `target_reserve_pct` at reset for a peer to qualify as under-burning (default 5.0).
    #[serde(default = "default_pacing_poke_min_surplus_pct")]
    pub pacing_poke_min_surplus_pct: f64,
    /// Consecutive minutes a pacing-surplus condition must persist before firing a scheduling poke (default 10).
    #[serde(default = "default_pacing_poke_idle_mins")]
    pub pacing_poke_idle_mins: u64,
    /// Maximum unblocked open items included in a scheduling poke candidate shortlist (default 12).
    #[serde(default = "default_pacing_poke_max_candidates")]
    pub pacing_poke_max_candidates: usize,
    /// Enable zero-token board hygiene & PM audit pokes from `peerswarm serve` (default true).
    #[serde(default = "default_true")]
    pub board_audit_enabled: bool,
    /// Hours of inactivity with zero live jobs/subagents/reviews/merges before an `in_progress`
    /// item or stalled bottleneck is flagged by `peerswarm audit` (default 4).
    #[serde(default = "default_board_audit_stale_wip_hours")]
    pub board_audit_stale_wip_hours: u64,
    /// Minimum cooldown minutes between data-driven board-drift audit pokes (default 120; 0 disables drift trigger).
    #[serde(default = "default_board_audit_drift_cooldown_mins")]
    pub board_audit_drift_cooldown_mins: u64,
    /// Hours between activity-gated periodic PM audit sweeps (default 6; 0 disables periodic sweep).
    #[serde(default = "default_board_audit_periodic_hours")]
    pub board_audit_periodic_hours: u64,
    /// Minimum item/merge/review updates since the previous PM audit required before firing an
    /// activity-gated periodic sweep (default 5; keeps idle/overnight repos at zero tokens).
    #[serde(default = "default_board_audit_min_churn_events")]
    pub board_audit_min_churn_events: usize,
    /// Hours of inactivity before an active-milestone `p0`/`p1` item is surfaced as aged (default 48).
    #[serde(default = "default_board_audit_aged_item_hours")]
    pub board_audit_aged_item_hours: u64,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            target_reserve_pct: default_target_reserve_pct(),
            moderate_below_pct: default_moderate_below_pct(),
            conserve_below_pct: default_conserve_below_pct(),
            failover_below_pct: default_failover_below_pct(),
            auto_failover: true,
            failover_cooldown_secs: default_failover_cooldown_secs(),
            standby_probe_interval_secs: default_standby_probe_interval_secs(),
            prime_standby_on_reset: true,
            max_concurrent_wip_per_peer: default_max_wip_per_peer(),
            max_pending_merges_before_throttle: default_max_pending_merges(),
            max_queued_hw_before_throttle: default_max_queued_hw(),
            pacing_poke_cooldown_mins: 0,
            pacing_poke_min_surplus_pct: default_pacing_poke_min_surplus_pct(),
            pacing_poke_idle_mins: default_pacing_poke_idle_mins(),
            pacing_poke_max_candidates: default_pacing_poke_max_candidates(),
            board_audit_enabled: true,
            board_audit_stale_wip_hours: default_board_audit_stale_wip_hours(),
            board_audit_drift_cooldown_mins: default_board_audit_drift_cooldown_mins(),
            board_audit_periodic_hours: default_board_audit_periodic_hours(),
            board_audit_min_churn_events: default_board_audit_min_churn_events(),
            board_audit_aged_item_hours: default_board_audit_aged_item_hours(),
        }
    }
}

fn default_target_reserve_pct() -> f64 {
    5.0
}
fn default_moderate_below_pct() -> f64 {
    15.0
}
fn default_conserve_below_pct() -> f64 {
    5.0
}
fn default_failover_below_pct() -> f64 {
    0.5
}
fn default_failover_cooldown_secs() -> u64 {
    1800
}
fn default_standby_probe_interval_secs() -> u64 {
    21600
}
fn default_max_wip_per_peer() -> usize {
    6
}
fn default_max_pending_merges() -> usize {
    6
}
fn default_max_queued_hw() -> usize {
    4
}
fn default_pacing_poke_min_surplus_pct() -> f64 {
    5.0
}
fn default_pacing_poke_idle_mins() -> u64 {
    10
}
fn default_pacing_poke_max_candidates() -> usize {
    12
}
fn default_board_audit_stale_wip_hours() -> u64 {
    4
}
fn default_board_audit_drift_cooldown_mins() -> u64 {
    120
}
fn default_board_audit_periodic_hours() -> u64 {
    6
}
fn default_board_audit_min_churn_events() -> usize {
    5
}
fn default_board_audit_aged_item_hours() -> u64 {
    48
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardConfig {
    /// Automatically start the collector + read-only LAN web dashboard when `peerswarm launch` runs
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Bind address (0.0.0.0 exposes read-only dashboard on LAN)
    #[serde(default = "default_dashboard_bind")]
    pub bind: String,
    /// HTTP port
    #[serde(default = "default_dashboard_port")]
    pub port: u16,
    /// Tmux window/session name for the background collector + dashboard
    #[serde(default = "default_dashboard_window")]
    pub window_name: String,
    /// Fast collector loop interval in seconds (panes, tokens, health, auto-failover)
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// Idle-gated tmux `/usage` probe interval in seconds (default 1800 = 30m)
    #[serde(default = "default_usage_probe_interval_secs")]
    pub usage_probe_interval_secs: u64,
    /// Local GPU `nvidia-smi` sampling interval in seconds
    #[serde(default = "default_gpu_poll_interval_secs")]
    pub gpu_poll_interval_secs: u64,
    /// Optional public HTTPS origin served via reverse proxy / Tailscale Serve
    /// (e.g. "https://raptor.tailc49225.ts.net:7788"). RP ID for passkeys is derived as its host.
    /// When unset, passkeys are disabled and cookies are only issued on local loopback origins.
    #[serde(default)]
    pub public_origin: Option<String>,
}

/// `[terminal]`: the dashboard's full-screen terminal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TerminalConfig {
    /// Let signed-in operators send keys to the coordinators' terminals (default true; false is view only).
    #[serde(default = "default_true")]
    pub control: bool,
}

impl Default for TerminalConfig {
    fn default() -> Self {
        Self { control: true }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicOriginInfo {
    /// Exact normalized HTTPS origin without trailing slash (e.g. "https://raptor.tailc49225.ts.net:7788")
    pub origin: String,
    /// Host (with optional :port, lowercase) as sent in HTTP Host header
    pub host_port: String,
    /// Hostname only (no port, lowercase) — used as WebAuthn RP ID
    pub rp_id: String,
}

impl DashboardConfig {
    /// Parse and validate `[dashboard] public_origin` (must be an `https://` origin).
    pub fn parsed_public_origin(&self) -> Option<PublicOriginInfo> {
        let raw = self.public_origin.as_deref()?.trim().trim_end_matches('/');
        let rest = raw.strip_prefix("https://")?;
        if rest.is_empty() || rest.contains('/') || rest.contains('@') || rest.contains(' ') {
            return None;
        }
        let host_port = rest.to_ascii_lowercase();
        let rp_id = if let Some(inner) = host_port.strip_prefix('[') {
            inner.split_once(']')?.0.to_string()
        } else {
            host_port
                .split_once(':')
                .map(|(h, _)| h)
                .unwrap_or(&host_port)
                .trim_end_matches('.')
                .to_string()
        };
        if rp_id.is_empty() {
            return None;
        }
        let origin = format!("https://{host_port}");
        Some(PublicOriginInfo {
            origin,
            host_port,
            rp_id,
        })
    }
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_dashboard_bind(),
            port: default_dashboard_port(),
            window_name: default_dashboard_window(),
            poll_interval_secs: default_poll_interval_secs(),
            usage_probe_interval_secs: default_usage_probe_interval_secs(),
            gpu_poll_interval_secs: default_gpu_poll_interval_secs(),
            public_origin: None,
        }
    }
}

fn default_dashboard_bind() -> String {
    "0.0.0.0".to_string()
}
fn default_dashboard_port() -> u16 {
    7788
}
fn default_dashboard_window() -> String {
    "dashboard".to_string()
}
fn default_poll_interval_secs() -> u64 {
    3
}
fn default_usage_probe_interval_secs() -> u64 {
    1800
}
fn default_gpu_poll_interval_secs() -> u64 {
    15
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummarizerConfig {
    /// Enable background fast-LLM summarization (DeepSeek / OpenAI-compatible API) for crisp UI/log titles & summaries
    #[serde(default)]
    pub enabled: bool,
    /// OpenAI-compatible API base URL (default: https://api.deepseek.com)
    #[serde(default = "default_summarizer_api_base")]
    pub api_base: String,
    /// Fast model ID (default: deepseek-v4-flash)
    #[serde(default = "default_summarizer_model")]
    pub model: String,
    /// Explicit environment override; omitted means DEEPSEEK_API_KEY only for
    /// the official DeepSeek HTTPS API, otherwise file-only. An empty value disables it.
    pub api_key_env: Option<String>,
    /// Optional 0600 secret file holding the API key (e.g. ~/.config/cuteafd/secrets/deepseek.key)
    pub api_key_file: Option<String>,
    /// Optional OpenRouter reasoning effort (e.g. high); absent uses fast non-thinking mode.
    pub reasoning_effort: Option<String>,
    /// Ordered alternate routes, attempted only on availability failures or missing credentials.
    #[serde(default)]
    pub fallbacks: Vec<SummarizerFallbackConfig>,
    /// Max entities summarized per background sweep (default 4)
    #[serde(default = "default_summarizer_batch")]
    pub batch_per_tick: usize,
    /// Minimum seconds between regenerating the live Swarm Pulse executive digest (default 90)
    #[serde(default = "default_summarizer_pulse_secs")]
    pub pulse_interval_secs: u64,
    /// Global maximum LLM summarizer API calls per minute (default 20)
    #[serde(default = "default_summarizer_max_calls_per_min")]
    pub max_calls_per_min: usize,
    /// Rolling hourly maximum of reasoning-route attempts, reserved before sending.
    /// At the limit, skip reasoning routes and use the configured fast routes.
    #[serde(default = "default_summarizer_reasoning_calls_per_hour")]
    pub max_reasoning_calls_per_hour: usize,
}

/// `[questions]`: quick questions about an item, answered by DeepSeek (item #165). Off by default. They also need
/// `[summarizer] enabled` and a fast DeepSeek route there, but not its call limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuestionsConfig {
    /// Let the operator ask questions. Nothing is sent until they do
    #[serde(default)]
    pub enabled: bool,
}

impl Default for QuestionsConfig {
    fn default() -> Self {
        Self { enabled: false }
    }
}

/// Independent credentials and pinned model for a secondary endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummarizerFallbackConfig {
    pub api_base: String,
    pub model: String,
    pub api_key_file: String,
    pub reasoning_effort: Option<String>,
}

impl Default for SummarizerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_base: default_summarizer_api_base(),
            model: default_summarizer_model(),
            api_key_env: None,
            api_key_file: None,
            reasoning_effort: None,
            fallbacks: Vec::new(),
            batch_per_tick: default_summarizer_batch(),
            pulse_interval_secs: default_summarizer_pulse_secs(),
            max_calls_per_min: default_summarizer_max_calls_per_min(),
            max_reasoning_calls_per_hour: default_summarizer_reasoning_calls_per_hour(),
        }
    }
}

fn default_summarizer_api_base() -> String {
    "https://api.deepseek.com".to_string()
}
fn default_summarizer_model() -> String {
    "deepseek-v4-flash".to_string()
}
fn default_summarizer_batch() -> usize {
    4
}
fn default_summarizer_pulse_secs() -> u64 {
    90
}
fn default_summarizer_max_calls_per_min() -> usize {
    20
}
fn default_summarizer_reasoning_calls_per_hour() -> usize {
    60
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OcrModelRoute {
    /// Model ID sent to the configured provider (e.g. `google/gemini-4-neon`, `anthropic/claude-fable-5.2`).
    pub model: String,
    /// Optional OpenRouter reasoning effort (`extra_body.reasoning.effort`: low|medium|high|xhigh).
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    /// Optional OCR CLI `--effort` preset (`low` | `medium` | `high`) controlling review rounds.
    #[serde(default)]
    pub ocr_effort: Option<String>,
    /// Optional per-route API base URL override (e.g. `"https://openrouter.ai/api"` or `"https://api.deepseek.com/v1"`).
    #[serde(default)]
    pub api_base: Option<String>,
    /// Optional per-route protocol override (`"openai"`, `"anthropic"`, `"openai-responses"`).
    #[serde(default)]
    pub protocol: Option<String>,
    /// Optional per-route explicit env var holding the API key (empty string disables env lookup).
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Optional per-route secret file holding the API key (e.g. `"~/.config/cuteafd/secrets/deepseek.key"`).
    #[serde(default)]
    pub api_key_file: Option<String>,
    /// Optional per-route changed-file cap above which OCR immediately falls back to the peer coordinator
    /// (overrides `[ocr].max_diff_files`; `None` or `Some(0)` falls through / unlimited).
    #[serde(default)]
    pub max_diff_files: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OcrVendorTiers {
    #[serde(default)]
    pub fast: Option<OcrModelRoute>,
    #[serde(default)]
    pub standard: Option<OcrModelRoute>,
    #[serde(default)]
    pub premium: Option<OcrModelRoute>,
    /// Optional lighter route used on R2+ (`round >= 2`) follow-up reviews across all tiers
    /// (`fast` / `standard` / `premium`) when configured.
    #[serde(default)]
    pub followup: Option<OcrModelRoute>,
}

impl OcrVendorTiers {
    pub fn route_for_tier(&self, tier: &str) -> Option<&OcrModelRoute> {
        match tier {
            "fast" => self.fast.as_ref().or(self.standard.as_ref()),
            "premium" => self.premium.as_ref().or(self.standard.as_ref()),
            _ => self.standard.as_ref().or(self.premium.as_ref()).or(self.fast.as_ref()),
        }
    }

    pub fn route_for_tier_round(&self, tier: &str, round: i64) -> Option<&OcrModelRoute> {
        if round >= 2 {
            if let Some(ref f) = self.followup {
                return Some(f);
            }
        }
        self.route_for_tier(tier)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OcrConfig {
    /// Enable Alibaba OpenCodeReview (`ocr`) preferentially for `--kind code` reviews (default toggle state).
    #[serde(default)]
    pub enabled: bool,
    /// Path or binary name for Alibaba OpenCodeReview CLI (default: `"ocr"`).
    #[serde(default = "default_ocr_binary")]
    pub binary: String,
    /// API base URL for OpenCodeReview (default: `"https://openrouter.ai/api/v1"`).
    #[serde(default = "default_ocr_api_base")]
    pub api_base: String,
    /// OCR provider protocol: `"openai"` (default for OpenRouter), `"anthropic"`, or `"openai-responses"`.
    #[serde(default = "default_ocr_protocol")]
    pub protocol: String,
    /// Optional explicit environment variable holding the API key.
    /// Empty string disables env lookup and reads strictly from `api_key_file`.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Secret file holding the API key (e.g. `"~/.ssh/open-router-peerswarm.apikey"`).
    #[serde(default)]
    pub api_key_file: Option<String>,
    /// Default OCR `--effort` preset (`low` | `medium` | `high`) when route omits `ocr_effort`.
    #[serde(default = "default_ocr_effort")]
    pub default_effort: String,
    /// Max concurrent OCR reviews running inside `peerswarm serve` (default: 2).
    #[serde(default = "default_ocr_max_concurrent")]
    pub max_concurrent: usize,
    /// Per-subtask concurrency passed to `ocr review --concurrency` (default: 4).
    #[serde(default = "default_ocr_subtask_concurrency")]
    pub subtask_concurrency: usize,
    /// Per-review timeout in minutes passed to `ocr review --timeout` (default: 12).
    #[serde(default = "default_ocr_timeout_mins")]
    pub timeout_mins: u64,
    /// Per-HTTP-request timeout in seconds written to OCR provider config (default: 300).
    #[serde(default = "default_ocr_http_timeout_secs")]
    pub http_timeout_secs: u64,
    /// Optional total token budget cap passed to `ocr review --max-tokens-budget` (0 = unlimited).
    #[serde(default)]
    pub max_tokens_budget: u64,
    /// Optional global changed-file cap above which OCR immediately falls back to the peer coordinator
    /// (`None` or `Some(0)` = unlimited; per-route `max_diff_files` takes precedence when set).
    #[serde(default)]
    pub max_diff_files: Option<usize>,
    /// Include OCR `--analysis` (Behavior/Impact/Maintainer report) in the saved Markdown report.
    #[serde(default)]
    pub include_analysis: bool,
    /// On follow-on review rounds (R2+), automatically narrow OCR diffs to delta commits since the
    /// prior completed review (or skip byte-identical files across rebases). Defaults to true.
    #[serde(default = "default_true")]
    pub delta_followups: bool,
    /// Optional comma-separated exclude globs passed to `ocr review --exclude`.
    #[serde(default)]
    pub exclude: Option<String>,
    /// Per-vendor cooldown (seconds) when API credits/billing/auth fail (default: 1800 = 30m).
    #[serde(default = "default_ocr_billing_cooldown_secs")]
    pub billing_cooldown_secs: u64,
    /// Per-vendor cooldown (seconds) on transient 429/5xx rate-limit errors (default: 300 = 5m).
    #[serde(default = "default_ocr_transient_cooldown_secs")]
    pub transient_cooldown_secs: u64,
    /// Additional git repositories (relative to repo root or absolute) searched for review branches/SHAs
    /// in addition to the main repo and discovered `.gitmodules` submodules.
    #[serde(default)]
    pub extra_repos: Vec<String>,
    /// Per-vendor (`google`, `anthropic`, `openai`, ...) model mapping by tier (`fast`, `standard`, `premium`).
    #[serde(default)]
    pub vendors: BTreeMap<String, OcrVendorTiers>,
    /// Optional per-peer overrides (`agy`, `claude`, `codex`) taking precedence over `vendors[peer.vendor]`.
    #[serde(default)]
    pub peers: BTreeMap<String, OcrVendorTiers>,
    /// Default state of the runtime OCR credit-fallback switch (default: false = off).
    /// When enabled, if a designated reviewer vendor is out of OCR credits (billing/auth failure),
    /// reviews fall back through `[[ocr.fallbacks]]` instead of falling back to peer-agent mail.
    #[serde(default)]
    pub fallback_enabled: bool,
    /// Ordered OCR fallback model chain (e.g. OpenRouter DeepSeek V4 Pro -> direct DeepSeek API)
    /// used when `fallback_enabled` is ON and the designated vendor is out of OCR credits.
    #[serde(default)]
    pub fallbacks: Vec<OcrModelRoute>,
}

impl Default for OcrConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            binary: default_ocr_binary(),
            api_base: default_ocr_api_base(),
            protocol: default_ocr_protocol(),
            api_key_env: None,
            api_key_file: None,
            default_effort: default_ocr_effort(),
            max_concurrent: default_ocr_max_concurrent(),
            subtask_concurrency: default_ocr_subtask_concurrency(),
            timeout_mins: default_ocr_timeout_mins(),
            http_timeout_secs: default_ocr_http_timeout_secs(),
            max_tokens_budget: 0,
            max_diff_files: None,
            include_analysis: false,
            delta_followups: true,
            exclude: None,
            billing_cooldown_secs: default_ocr_billing_cooldown_secs(),
            transient_cooldown_secs: default_ocr_transient_cooldown_secs(),
            extra_repos: Vec::new(),
            vendors: BTreeMap::new(),
            peers: BTreeMap::new(),
            fallback_enabled: false,
            fallbacks: Vec::new(),
        }
    }
}

impl OcrConfig {
    /// Resolve the configured OCR route for a target reviewer peer and tier (R1) without swapping vendors.
    pub fn route_for_peer<'a>(&'a self, peer_id: &str, vendor: &str, tier: &str) -> Option<&'a OcrModelRoute> {
        self.route_for_peer_round(peer_id, vendor, tier, 1)
    }

    /// Resolve the configured OCR route for a target reviewer peer, tier, and review round without
    /// swapping vendors. When `round >= 2`, prefers an explicit `followup` route on the matching
    /// peer/vendor config across all tiers (including `premium`).
    pub fn route_for_peer_round<'a>(
        &'a self,
        peer_id: &str,
        vendor: &str,
        tier: &str,
        round: i64,
    ) -> Option<&'a OcrModelRoute> {
        if let Some(p_tiers) = self.peers.get(peer_id) {
            if let Some(r) = p_tiers.route_for_tier_round(tier, round) {
                return Some(r);
            }
        }
        self.vendors
            .get(vendor)
            .and_then(|v_tiers| v_tiers.route_for_tier_round(tier, round))
    }

    /// Every configured route: each vendor's and peer's tiers (including `followup`), and the fallbacks.
    pub fn routes(&self) -> impl Iterator<Item = &OcrModelRoute> {
        let tiers = self.vendors.values().chain(self.peers.values());
        tiers
            .flat_map(|t| [&t.fast, &t.standard, &t.premium, &t.followup])
            .flatten()
            .chain(&self.fallbacks)
    }

    pub fn is_configured(&self) -> bool {
        !self.vendors.is_empty() || !self.peers.is_empty()
    }

    pub fn has_fallback_configured(&self) -> bool {
        !self.fallbacks.is_empty()
    }
}

fn default_ocr_binary() -> String {
    "ocr".to_string()
}
fn default_ocr_api_base() -> String {
    "https://openrouter.ai/api/v1".to_string()
}
fn default_ocr_protocol() -> String {
    "openai".to_string()
}
fn default_ocr_effort() -> String {
    "medium".to_string()
}
fn default_ocr_max_concurrent() -> usize {
    2
}
fn default_ocr_subtask_concurrency() -> usize {
    4
}
fn default_ocr_timeout_mins() -> u64 {
    12
}
fn default_ocr_http_timeout_secs() -> u64 {
    300
}
fn default_ocr_billing_cooldown_secs() -> u64 {
    1800
}
fn default_ocr_transient_cooldown_secs() -> u64 {
    300
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryConfig {
    /// Optional path to an external read-only GPU/host SQLite telemetry DB (e.g. gpu-powerd-webui / nvidiatempgraph).
    /// When set and readable, PeerSwarm reads fleet GPU/host metrics from it instead of spawning nvidia-smi.
    pub external_gpu_db: Option<String>,
    /// Optional host-ID alias map for external telemetry rows (e.g. { local = "raptor", oliver = "maxq" }).
    #[serde(default)]
    pub host_aliases: BTreeMap<String, String>,
    /// Optional per-host preferred primary mount path for dashboard disk display
    /// (e.g. { raptor = "/mnt/fast8t", maxq = "/data" }). Fallback orders by largest total_gib descending.
    #[serde(default)]
    pub primary_disk_paths: BTreeMap<String, String>,
    /// Primary compute hosts evaluated for GPU utilization & idle alerting (empty = all sampled hosts).
    #[serde(default)]
    pub alert_hosts: Vec<String>,
    /// Send a rate-limited alert mail to master when alert_hosts stay idle for >= this many minutes
    /// with 0 held hardware locks while open items exist (0 = disabled).
    #[serde(default)]
    pub idle_alert_mins: u64,
    /// GPU utilization % below which a GPU counts as idle (default 10.0).
    #[serde(default = "default_idle_util_threshold_pct")]
    pub idle_util_threshold_pct: f64,
    /// Minimum minutes between consecutive GPU-idle alert mails to master (default 60).
    #[serde(default = "default_idle_alert_cooldown_mins")]
    pub idle_alert_cooldown_mins: u64,
    /// Watch how often each host's GPU samples arrive in `external_gpu_db`, and alert the operator and the duty
    /// steward when a host slows to under half its usual rate or stops (default true; needs `external_gpu_db`).
    #[serde(default = "default_true")]
    pub cadence_alert: bool,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            external_gpu_db: None,
            host_aliases: BTreeMap::new(),
            primary_disk_paths: BTreeMap::new(),
            alert_hosts: Vec::new(),
            idle_alert_mins: 0,
            idle_util_threshold_pct: default_idle_util_threshold_pct(),
            idle_alert_cooldown_mins: default_idle_alert_cooldown_mins(),
            cadence_alert: true,
        }
    }
}

fn default_idle_util_threshold_pct() -> f64 {
    10.0
}

fn default_idle_alert_cooldown_mins() -> u64 {
    60
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GithubConfig {
    #[serde(default)]
    pub enabled: bool,
    pub repo: Option<String>,
    /// Sync item kinds automatically when gh sync runs (default: ["feature"])
    #[serde(default = "default_gh_issue_kinds")]
    pub issue_kinds: Vec<String>,
    #[serde(default = "default_true")]
    pub pr_on_merge: bool,
    /// Optional list of "owner/repo" repositories monitored by `peerswarm serve` (pure `gh api`, zero LLM cost).
    /// New external issues/PRs/comments trigger a single digest mail to master.
    #[serde(default)]
    pub watch_repos: Vec<String>,
    /// Polling interval in seconds for `watch_repos` (default 1800 = 30m).
    #[serde(default = "default_gh_watch_interval_secs")]
    pub watch_interval_secs: u64,
    /// GitHub logins to ignore in `watch_repos` alerts (e.g. your own operator/bot logins).
    #[serde(default)]
    pub watch_ignore_authors: Vec<String>,
    /// Read-only contribution-inbox worker, independent of outbound GitHub mirroring.
    #[serde(default)]
    pub intake_enabled: bool,
    /// Account IDs for owner attribution in the inbox (no command authority).
    #[serde(default)]
    pub intake_owner_ids: Vec<i64>,
    /// Optional display-only login classification when no owner IDs are configured.
    #[serde(default)]
    pub intake_owner_logins: Vec<String>,

    // --- GitHub Inbox v2 (#1696) ---
    /// Enable read-only GitHub Inbox v2 (`/notifications` + DeepSeek first-pass summary + Web Push).
    /// When enabled, retires legacy `poll_watched_repos` and `github_intake` self-alerts.
    #[serde(default)]
    pub inbox_v2_enabled: bool,
    /// Base polling interval in seconds for `/notifications` (honors `X-Poll-Interval` floor; default 60s).
    #[serde(default = "default_gh_inbox_poll_interval_secs")]
    pub inbox_poll_interval_secs: u64,
    /// Interval in seconds before rechecking active `status = 'new'` threads via ETag (default 180s).
    #[serde(default = "default_gh_inbox_reply_recheck_secs")]
    pub inbox_reply_recheck_secs: u64,
    /// Safety overlap window in seconds subtracted from `poll_cursor` for `since=` queries (default 300s).
    #[serde(default = "default_gh_inbox_overlap_secs")]
    pub inbox_overlap_secs: u64,
    /// Max `/notifications` pages fetched per tick before checkpointing progress (default 10 = 500 threads).
    #[serde(default = "default_gh_inbox_max_notification_pages")]
    pub inbox_max_notification_pages: usize,
    /// Max pending threads hydrated per tick (default 30).
    #[serde(default = "default_gh_inbox_hydrate_per_tick")]
    pub inbox_hydrate_per_tick: usize,
    /// Max active `new` threads ETag-rechecked per tick in round-robin order (default 25).
    #[serde(default = "default_gh_inbox_recheck_per_tick")]
    pub inbox_recheck_per_tick: usize,
    /// Cooldown in seconds between auto-handle dispatches on the same thread (default 900s = 15m).
    #[serde(default = "default_gh_inbox_auto_cooldown_secs")]
    pub inbox_auto_cooldown_secs: u64,
    /// Lookback horizon in hours for the initial seed sweep (default 72h).
    #[serde(default = "default_gh_inbox_initial_lookback_hours")]
    pub inbox_initial_lookback_hours: u64,
    /// Send Web Push alerts for new post-seed external events (default true).
    #[serde(default = "default_true")]
    pub inbox_push_enabled: bool,
    /// Exclude `[bot]` accounts and `user.type == "Bot"` from external events (default true).
    #[serde(default = "default_true")]
    pub inbox_ignore_bots: bool,
    /// Optional bot logins allowed through even when `inbox_ignore_bots = true`.
    #[serde(default)]
    pub inbox_bot_allowlist: Vec<String>,
    /// If true, registered agent replies (`github_agent_posts`) auto-clear cards; default false keeps card `new` with "Answered by <peer>".
    #[serde(default)]
    pub inbox_agent_reply_clears: bool,
    /// Owner GitHub account IDs for Inbox v2 (falls back to `intake_owner_ids` and cached `GET /user`).
    #[serde(default)]
    pub inbox_owner_ids: Vec<i64>,
    /// Owner GitHub logins for Inbox v2 (falls back to `intake_owner_logins` U `watch_ignore_authors` and cached `GET /user`).
    #[serde(default)]
    pub inbox_owner_logins: Vec<String>,
    /// Repositories owned by the operator for inbound vs outbound classification (falls back to `[github].repo` U `watch_repos`).
    #[serde(default)]
    pub inbox_owned_repos: Vec<String>,
}

impl Default for GithubConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            repo: None,
            issue_kinds: default_gh_issue_kinds(),
            pr_on_merge: true,
            watch_repos: Vec::new(),
            watch_interval_secs: default_gh_watch_interval_secs(),
            watch_ignore_authors: Vec::new(),
            intake_enabled: false,
            intake_owner_ids: Vec::new(),
            intake_owner_logins: Vec::new(),
            inbox_v2_enabled: false,
            inbox_poll_interval_secs: default_gh_inbox_poll_interval_secs(),
            inbox_reply_recheck_secs: default_gh_inbox_reply_recheck_secs(),
            inbox_overlap_secs: default_gh_inbox_overlap_secs(),
            inbox_max_notification_pages: default_gh_inbox_max_notification_pages(),
            inbox_hydrate_per_tick: default_gh_inbox_hydrate_per_tick(),
            inbox_recheck_per_tick: default_gh_inbox_recheck_per_tick(),
            inbox_auto_cooldown_secs: default_gh_inbox_auto_cooldown_secs(),
            inbox_initial_lookback_hours: default_gh_inbox_initial_lookback_hours(),
            inbox_push_enabled: true,
            inbox_ignore_bots: true,
            inbox_bot_allowlist: Vec::new(),
            inbox_agent_reply_clears: false,
            inbox_owner_ids: Vec::new(),
            inbox_owner_logins: Vec::new(),
            inbox_owned_repos: Vec::new(),
        }
    }
}

fn default_gh_inbox_poll_interval_secs() -> u64 {
    60
}

fn default_gh_inbox_reply_recheck_secs() -> u64 {
    180
}

fn default_gh_inbox_overlap_secs() -> u64 {
    300
}

fn default_gh_inbox_max_notification_pages() -> usize {
    10
}

fn default_gh_inbox_hydrate_per_tick() -> usize {
    30
}

fn default_gh_inbox_recheck_per_tick() -> usize {
    25
}

fn default_gh_inbox_auto_cooldown_secs() -> u64 {
    900
}

fn default_gh_inbox_initial_lookback_hours() -> u64 {
    72
}

fn default_gh_watch_interval_secs() -> u64 {
    1800
}

fn default_gh_issue_kinds() -> Vec<String> {
    vec!["feature".to_string()]
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorktreeConfig {
    /// Optional shell command executed inside a freshly created worktree
    pub post_create_hook: Option<String>,
    /// Optional extra directories to watch for leaked worktrees in `disk`/`gc`
    #[serde(default)]
    pub extra_roots: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CacheConfig {
    /// Subdirectory under state_dir (default: "caches")
    #[serde(default = "default_caches_subdir")]
    pub subdir: String,
    /// Optional extra cache paths to display in `peerswarm disk`
    #[serde(default)]
    pub extra_paths: Vec<String>,
}

fn default_caches_subdir() -> String {
    "caches".to_string()
}

/// Cleanup on every build host (#585).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GcConfig {
    /// The multi-host cleanup engine (CuteAFD `scripts/dev/cache-gc`, #584), relative to the repository
    /// root and run by direct argv (no shell). Empty: only this host's own `peerswarm gc` kinds are offered,
    /// and the Clean up all hosts card says fleet cleanup is not configured.
    #[serde(default)]
    pub fleet_command: String,
    /// Optional override for one engine preview step's `--remote-timeout` (seconds; clamped to
    /// 60..=7200, defaults to `host_gc::ENGINE_PLAN_SECS` = 900 s).
    #[serde(default)]
    pub engine_plan_secs: Option<u64>,
    /// Optional override for one engine apply step's `--apply-timeout` (seconds; clamped to
    /// 60..=14400, defaults to `host_gc::ENGINE_APPLY_SECS` = 1800 s).
    #[serde(default)]
    pub engine_apply_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    /// Adapter type: "agy", "claude", "codex", "grok", or "custom"
    pub cli: String,
    /// Vendor label: "google", "anthropic", "openai", "xai", etc.
    pub vendor: String,
    /// Executable path or command name (defaults to `cli`)
    pub executable: Option<String>,
    /// Primary coordinator model ID
    pub model: String,
    /// Optional reasoning effort ("low", "medium", "high", "xhigh", "max")
    pub effort: Option<String>,
    /// Run in full autonomous/yolo permission bypass mode
    #[serde(default = "default_true")]
    pub yolo: bool,
    /// Enable vendor remote-control flag if supported (e.g. --remote-control)
    #[serde(default)]
    pub remote_control: bool,
    /// Optional remote-control session name (for claude --remote-control <name>)
    pub remote_control_name: Option<String>,
    /// Extra CLI arguments appended on launch
    #[serde(default)]
    pub extra_args: Vec<String>,
    /// Extra writable directories passed via --add-dir
    #[serde(default)]
    pub add_dirs: Vec<String>,
    /// Extra environment variables exported in the peer's tmux pane
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Commands typed into the TUI via tmux after launch (e.g. ["/remote-control"])
    #[serde(default)]
    pub post_start_commands: Vec<String>,
    /// Optional initial activation prompt sent after post_start_commands
    pub activate_prompt: Option<String>,
    /// Optional pinned session ID to resume across launches (otherwise auto-generated & persisted)
    pub session_id: Option<String>,
    /// Subagent tier mapping hints (fast / standard / premium)
    #[serde(default)]
    pub tiers: TierModels,
    /// Optional explicit list of tiers this peer is allowed to handle (e.g. `["fast"]` for a
    /// fast-tier-only coordinator). Empty/omitted means all tiers (`["fast", "standard", "premium"]`).
    #[serde(default)]
    pub supported_tiers: Vec<String>,
    /// Monthly subscription cost in USD (used when `accounts` is empty)
    #[serde(default)]
    pub plan_usd: Option<f64>,
    /// Optional stop/restart signal override ("SIGKILL" or "SIGTERM"; defaults to SIGKILL for claude on restart to avoid marking async subagents cancelled, SIGTERM otherwise)
    pub stop_signal: Option<String>,
    /// Optional task-kind affinity boost for `peerswarm schedule` (e.g. ["perf", "duel", "research"])
    #[serde(default)]
    pub affinity_kinds: Vec<String>,
    /// Optional per-vendor burn-pace multiplier (default 1.0, clamped 0.25..=3.0).
    /// Values > 1.0 bias faster early-cycle burn (u^M curve) while still converging smoothly to
    /// `budget.target_reserve_pct` (~5%) at expiration; values < 1.0 conserve more early in the cycle.
    #[serde(default = "default_pace_multiplier")]
    pub pace_multiplier: f64,
    /// Optional multi-account pool (e.g. multiple Claude subscriptions with distinct credential dirs)
    #[serde(default)]
    pub accounts: Vec<AccountConfig>,
}

impl PeerConfig {
    /// Returns true if this peer is permitted to accept work of `tier` (`fast` / `standard` / `premium`).
    /// An empty `supported_tiers` list defaults to supporting all tiers.
    pub fn supports_tier(&self, tier: &str) -> bool {
        if self.supported_tiers.is_empty() {
            return true;
        }
        let wanted = tier.trim();
        self.supported_tiers
            .iter()
            .any(|t| t.trim().eq_ignore_ascii_case(wanted))
    }

    /// Canonical normalized list of supported tiers for this peer.
    pub fn effective_supported_tiers(&self) -> Vec<String> {
        if self.supported_tiers.is_empty() {
            return vec![
                "fast".to_string(),
                "standard".to_string(),
                "premium".to_string(),
            ];
        }
        let mut out = Vec::new();
        for t in &self.supported_tiers {
            let norm = t.trim().to_ascii_lowercase();
            if !norm.is_empty() && !out.contains(&norm) {
                out.push(norm);
            }
        }
        out
    }

    /// True when this peer is restricted to a proper subset of tiers (e.g. `["fast"]`).
    pub fn is_tier_restricted(&self) -> bool {
        !self.supported_tiers.is_empty()
            && !(self.supports_tier("fast")
                && self.supports_tier("standard")
                && self.supports_tier("premium"))
    }
}

fn default_pace_multiplier() -> f64 {
    1.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountConfig {
    /// Short identifier (e.g. "tpurtell", "vimoin")
    pub id: String,
    /// Monthly subscription cost in USD
    #[serde(default)]
    pub plan_usd: Option<f64>,
    /// Environment variables exported when launching on this account (`~/` and `$HOME` expanded)
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Environment variables explicitly unset when launching on this account
    #[serde(default)]
    pub unset_env: Vec<String>,
    /// Optional executable override for this account
    pub executable: Option<String>,
    /// Optional per-account CLI profile/data directory (`~/` and `$HOME` expanded),
    /// e.g. `"~/.gemini/antigravity-cli-birdwhiz"` for a secondary `agy2` account so token tailing,
    /// subagent discovery, session indexing, and cross-profile switches track each profile cleanly.
    #[serde(default)]
    pub profile_dir: Option<String>,
    /// Optional extra CLI args appended for this account
    #[serde(default)]
    pub extra_args: Vec<String>,
}

impl PeerConfig {
    /// Returns configured accounts or a single synthetic `"default"` account from `plan_usd`.
    pub fn effective_accounts(&self) -> Vec<AccountConfig> {
        if !self.accounts.is_empty() {
            self.accounts.clone()
        } else {
            vec![AccountConfig {
                id: "default".to_string(),
                plan_usd: self.plan_usd,
                env: BTreeMap::new(),
                unset_env: Vec::new(),
                executable: None,
                profile_dir: None,
                extra_args: Vec::new(),
            }]
        }
    }

    pub fn find_account(&self, account_id: &str) -> Option<AccountConfig> {
        self.effective_accounts()
            .into_iter()
            .find(|a| a.id == account_id)
    }
}

pub fn expand_env_value(raw: &str) -> String {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/root".to_string());
    if let Some(rest) = raw.strip_prefix("~/") {
        format!("{home}/{rest}")
    } else if raw == "~" {
        home
    } else {
        raw.replace("$HOME", &home).replace("${HOME}", &home)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TierModels {
    pub fast: Option<String>,
    pub standard: Option<String>,
    pub premium: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ResourcesConfig {
    /// Canonical lock order; every multi-lock acquisition sorts by this order to prevent deadlock.
    #[serde(default)]
    pub order: Vec<String>,
    /// Named resources with capacity (1 = exclusive mutex, >1 = counting slots)
    #[serde(default)]
    pub definitions: BTreeMap<String, ResourceDef>,
    /// Named resource pools for `peerswarm resource pick --pool <name>`
    #[serde(default)]
    pub pools: BTreeMap<String, ResourcePoolDef>,
    /// Optional legacy env var compatibility prefix (e.g. "CUTEAFD_HW" exports CUTEAFD_HW_LOCKS_HELD)
    pub compat_env_prefix: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceDef {
    #[serde(default = "default_one")]
    pub capacity: usize,
    #[serde(default)]
    pub description: String,
    /// Optional SSH host owning this resource (None = local coordinator host, e.g. raptor).
    /// Used for host-scoped lock validation, `resource pick --probe-ssh`, remote PSI gating,
    /// and `resource status` host display.
    pub ssh_host: Option<String>,
    /// Optional hosts this lock covers when two or more hosts share it (e.g. the `sparks` serving
    /// pool covers every Spark). Read by `peerswarm resource exclusive-hosts`; empty = `ssh_host`,
    /// else the local coordinator host (`sparks` alone defaults to remote hosts whose role starts
    /// with `spark`).
    #[serde(default)]
    pub hosts: Vec<String>,
    /// Optional default `CARGO_BUILD_JOBS` environment cap per slot (e.g. `8` for `maxq-build`).
    /// Applied as a default env cap across coordinator `resource exec`, durable jobs, and nested
    /// worker `resource exec` (using the parent's held locks), preserving a lower positive caller
    /// value. Note: this is a default env cap, not a hard limit — an explicit `cargo -j N` flag
    /// or inner command overriding `CARGO_BUILD_JOBS` still wins.
    #[serde(default)]
    pub default_build_jobs: Option<u32>,
    /// Optional PSI pressure gate checked before granting NEW slots on this resource.
    /// Delays new grants when CPU/memory PSI exceeds threshold; never stops running jobs.
    #[serde(default)]
    pub pressure_check: Option<bool>,
    /// A host cleanup or storage scan (#585) reserves every lock that covers its host, in one gate
    /// ticket held for the whole operation. `false` leaves this lock out: a device lock (a GPU)
    /// that a cleanup never touches. The in-use check before every cleanup step still sees an
    /// exclusive or serving lease on it.
    #[serde(default = "default_true")]
    pub gc_reserve: bool,
    /// Optional CPU PSI `some avg10` threshold (default: 10.0) when `pressure_check = true`.
    #[serde(default)]
    pub max_cpu_psi_avg10: Option<f64>,
    /// Optional memory PSI `some avg10` threshold (default: 5.0) when `pressure_check = true`.
    #[serde(default)]
    pub max_mem_psi_avg10: Option<f64>,
    /// Optional device/export identifier for pool env export (e.g. `"0"` / `"1"` for `gpu0` / `gpu1`).
    #[serde(default)]
    pub device_id: Option<String>,
    /// Optional explicit fail-closed teardown policy for this resource (`None` defaults to the
    /// legacy name rule `sparks`/`export-mem`/`gpu*`/`*-gpu` OR membership in a fail-closed
    /// allocatable pool).
    #[serde(default)]
    pub fail_closed_teardown: Option<bool>,
}

fn default_one() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourcePoolDef {
    pub members: Vec<String>,
    #[serde(default)]
    pub fallback: Vec<String>,
    /// Whether this pool supports unified count-based allocation (`<pool>:<N>`).
    #[serde(default)]
    pub allocatable: bool,
    /// Optional env var exported with CSV of granted member `device_id` (else `ssh_host`, else name).
    #[serde(default)]
    pub export_env: Option<String>,
    /// Optional env var exported with CSV of granted concrete lock names (e.g. `PEERSWARM_GPU_LOCKS`).
    #[serde(default)]
    pub export_locks_env: Option<String>,
    /// When true, pool allocation takes ALL `0..cap(m)` slots on any picked/assigned member `m`.
    #[serde(default)]
    pub exclusive_members: bool,
    /// Optional companion resources that must be co-acquired (all slots) whenever a member is
    /// allocated through this pool (e.g. `{ kakapo = ["kakapo-gpu"] }`).
    #[serde(default)]
    pub member_companions: BTreeMap<String, Vec<String>>,
    /// Optional temporary legacy bare alias expansion (e.g. bare `sparks` -> `["ostrich","dodo","emu","kiwi"]`).
    #[serde(default)]
    pub legacy_bare_members: Vec<String>,
}

impl ResourcesConfig {
    /// True iff at least one configured `[resources.pools.<name>]` has `allocatable = true`.
    pub fn config_pools_active(&self) -> bool {
        self.pools.values().any(|p| p.allocatable)
    }
}

/// Parse a `<pool>:<N>` counted pool request token (`N >= 1`). Returns `None` for concrete locks
/// or malformed tokens.
pub fn parse_pool_count_token(tok: &str) -> Option<(&str, usize)> {
    let (pool, cnt_raw) = tok.split_once(':')?;
    if pool.is_empty()
        || cnt_raw.is_empty()
        || cnt_raw.contains(':')
        || !cnt_raw.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let count = cnt_raw.parse::<usize>().ok()?;
    (count > 0).then_some((pool, count))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedResourceRequest {
    /// Sorted concrete lock names (including any concrete locks expanded from legacy bare aliases).
    pub concrete: Vec<String>,
    /// Counted pool requests (`pool_name -> count`, `count >= 1`).
    pub pool_counts: BTreeMap<String, usize>,
    /// Canonical tokens persisted to `resource_tickets.resources_json` (sorted concrete locks + `<pool>:<N>`).
    pub canonical_tokens: Vec<String>,
    /// Legacy bare pool aliases (e.g. `["sparks"]`) expanded into `concrete` when `allocatable = true`.
    pub legacy_bare_aliases: Vec<String>,
}

impl ParsedResourceRequest {
    pub fn has_pool_counts(&self) -> bool {
        !self.pool_counts.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColabConfig {
    /// Enable the Google Colab overflow compute lane, background telemetry poller, and orphan watchdog.
    #[serde(default)]
    pub enabled: bool,
    /// Path or executable name for the Google Colab CLI (default: "colab").
    #[serde(default = "default_colab_bin")]
    pub colab_bin: String,
    /// Default GPU accelerator SKU (default: "G4" — RTX PRO 6000 Blackwell SM120, 96 GB VRAM, 11.20 CU/hr).
    #[serde(default = "default_colab_gpu")]
    pub default_gpu: String,
    /// Maximum concurrent Colab jobs across the swarm (default: 2).
    #[serde(default = "default_colab_max_concurrent_jobs")]
    pub max_concurrent_jobs: u32,
    /// Default per-job CU safety cap (default: 30.0 CU). No daily pacing cap per Ask #24.
    #[serde(default = "default_colab_cu_cap")]
    pub default_cu_cap: f64,
    /// Default per-job wall-clock timeout in seconds (default: 7200s = 2h).
    #[serde(default = "default_colab_max_run_secs")]
    pub default_max_run_secs: u64,
    /// Provisioning timeout in seconds for `colab new` (default: 90s).
    #[serde(default = "default_colab_provision_timeout_secs")]
    pub provision_timeout_secs: u64,
    /// Background telemetry poll cadence in seconds when 0 Colab jobs/assignments are active (default: 300s).
    #[serde(default = "default_colab_idle_poll_secs")]
    pub idle_poll_secs: u64,
    /// Background telemetry poll cadence in seconds when >=1 Colab job/assignment is active (default: 60s).
    #[serde(default = "default_colab_active_poll_secs")]
    pub active_poll_secs: u64,
    /// Low-balance warning threshold in CU surfaced in status & dashboard (default: 250.0 CU).
    #[serde(default = "default_colab_warn_low_balance_cu")]
    pub warn_low_balance_cu: f64,
    /// Grace window in seconds before auto-reaping an orphaned swarm-owned (`<session_prefix>*`) session (default: 120s).
    #[serde(default = "default_colab_orphan_grace_secs")]
    pub orphan_grace_secs: u64,
    /// Prefix identifying swarm-owned Colab sessions (default: "ps-j"). Non-matching sessions are never stopped.
    #[serde(default = "default_colab_session_prefix")]
    pub session_prefix: String,
    /// Interval in seconds between in-job CU usage cap checks inside the Colab supervisor (default: 30s).
    #[serde(default = "default_colab_monitor_poll_secs")]
    pub monitor_poll_secs: u64,
    /// Delay in seconds between the two `colab sessions` absence checks when provisioning ends without an endpoint (default: 15s).
    #[serde(default = "default_colab_absent_recheck_delay_secs")]
    pub absent_recheck_delay_secs: u64,
}

impl Default for ColabConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            colab_bin: default_colab_bin(),
            default_gpu: default_colab_gpu(),
            max_concurrent_jobs: default_colab_max_concurrent_jobs(),
            default_cu_cap: default_colab_cu_cap(),
            default_max_run_secs: default_colab_max_run_secs(),
            provision_timeout_secs: default_colab_provision_timeout_secs(),
            idle_poll_secs: default_colab_idle_poll_secs(),
            active_poll_secs: default_colab_active_poll_secs(),
            warn_low_balance_cu: default_colab_warn_low_balance_cu(),
            orphan_grace_secs: default_colab_orphan_grace_secs(),
            session_prefix: default_colab_session_prefix(),
            monitor_poll_secs: default_colab_monitor_poll_secs(),
            absent_recheck_delay_secs: default_colab_absent_recheck_delay_secs(),
        }
    }
}

fn default_colab_bin() -> String {
    "colab".to_string()
}

fn default_colab_gpu() -> String {
    "G4".to_string()
}

fn default_colab_max_concurrent_jobs() -> u32 {
    2
}

fn default_colab_cu_cap() -> f64 {
    30.0
}

fn default_colab_max_run_secs() -> u64 {
    7200
}

fn default_colab_provision_timeout_secs() -> u64 {
    90
}

fn default_colab_idle_poll_secs() -> u64 {
    300
}

fn default_colab_active_poll_secs() -> u64 {
    60
}

fn default_colab_warn_low_balance_cu() -> f64 {
    250.0
}

fn default_colab_orphan_grace_secs() -> u64 {
    120
}

fn default_colab_session_prefix() -> String {
    "ps-j".to_string()
}

fn default_colab_monitor_poll_secs() -> u64 {
    30
}

/// Minimum allowed `colab.absent_recheck_delay_secs` in production config (Review #241 NIT 1).
pub const MIN_COLAB_ABSENT_RECHECK_DELAY_SECS: u64 = 15;

fn default_colab_absent_recheck_delay_secs() -> u64 {
    MIN_COLAB_ABSENT_RECHECK_DELAY_SECS
}

impl ColabConfig {
    /// Effective minimum-clamped delay between the two absence checks (never below 15s in production).
    pub fn effective_absent_recheck_delay_secs(&self) -> u64 {
        self.absent_recheck_delay_secs
            .max(MIN_COLAB_ABSENT_RECHECK_DELAY_SECS)
    }
}

/// Per-host worker compatibility policy for coordinator-to-worker dispatch (Review #267 I1).
///
/// Defaults to `Required` (including for any unlisted host or host alias).
/// `Legacy` MUST be configured explicitly by exact host name (e.g. `kakapo`, `cassowary` until
/// their approved worker cutover) and skips coordinator + unit `worker-compat` checks while
/// logging explicit visibility notices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerCompatPolicy {
    #[default]
    Required,
    Legacy,
}

impl WorkerCompatPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            WorkerCompatPolicy::Required => "required",
            WorkerCompatPolicy::Legacy => "legacy",
        }
    }
}

impl<'de> serde::Deserialize<'de> for WorkerCompatPolicy {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        match raw.as_str() {
            "required" => Ok(WorkerCompatPolicy::Required),
            "legacy" => Ok(WorkerCompatPolicy::Legacy),
            _ => Err(serde::de::Error::custom(format!(
                "invalid worker_compat policy {:?}: expected exact lowercase \"required\" or \"legacy\"",
                raw
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteHostConfig {
    pub host: String,
    #[serde(default)]
    pub role: String,
    /// Paths on the remote host to inspect with `peerswarm disk --remotes`
    #[serde(default)]
    pub watch_paths: Vec<String>,
    /// Optional remote canonical git checkout path used by `peerswarm job run --host <h> --sync`
    /// (defaults to `$HOME/Developer/<project.name>` on the remote host)
    #[serde(default)]
    pub remote_repo: Option<String>,
    /// Optional explicit path to the `peerswarm` worker executable on this remote host
    /// (must be an absolute `/...` path or `~/...`; matched by exact `host` name only).
    #[serde(default)]
    pub peerswarm_bin: Option<String>,
    /// Coordinator-to-worker compatibility policy for this exact host name (`"required"` default,
    /// or explicit `"legacy"` for hosts without a worker binary until their approved cutover).
    #[serde(default)]
    pub worker_compat: WorkerCompatPolicy,
    /// #677: `peerswarm serve` probes this host's GPU driver path every 5 minutes over SSH (nvidia-smi and CUDA init
    /// times, dmesg hang lines, stuck nvidia-smi) and, at most hourly while its GPU lock is free, runs a ~1 s GPU
    /// benchmark. It alerts once per episode and never restarts anything. Default false.
    #[serde(default)]
    pub health_probe: bool,
    /// The `[resources]` lock that guards this host's GPU, for the benchmark. Default: the lock named like the host,
    /// if there is one; with no lock there is no benchmark.
    #[serde(default)]
    pub gpu_lock: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Workspace {
    pub repo_root: PathBuf,
    pub config_path: PathBuf,
    pub config: Config,
    pub host_role: HostRole,
    pub canonical_host_name: Option<String>,
    pub coordinator_host: Option<String>,
    pub state_dir: PathBuf,
    pub peers_dir: PathBuf,
    pub caches_dir: PathBuf,
    pub work_dir: PathBuf,
    pub data_dir: PathBuf,
    pub db_path: PathBuf,
    pub sessions_path: PathBuf,
    pub swarm_log_path: PathBuf,
}

impl Workspace {
    /// Discover workspace by checking explicit override (`--root`), `PEERSWARM_ROOT`, or walking
    /// upward from CWD (resolving git common dir so worktrees inside `peerswarm.state/peers/...`
    /// automatically share the main checkout's `peerswarm.toml` and `peerswarm.state/`!).
    ///
    /// Explicit `--root` or `PEERSWARM_ROOT` ALWAYS wins when that directory contains
    /// `peerswarm.toml` — it NEVER walks up to an enclosing parent repo's `peerswarm.state/`!
    pub fn discover(explicit_root: Option<&Path>) -> Result<Self> {
        let explicit = if let Some(p) = explicit_root {
            Some(p.to_path_buf())
        } else {
            std::env::var("PEERSWARM_ROOT")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        };

        if let Some(exp) = explicit {
            let exp = exp.canonicalize().unwrap_or(exp);
            if exp.join(CONFIG_FILENAME).is_file() {
                return Self::load_from_root(exp);
            }
            bail!(
                "explicit --root / PEERSWARM_ROOT '{}' does not contain {}",
                exp.display(),
                CONFIG_FILENAME
            );
        }

        let cwd = std::env::current_dir().context("cannot determine current directory")?;
        Self::discover_from_dir(&cwd)
    }

    /// Implicit CWD-style workspace discovery starting at `start`: walks up to find
    /// `peerswarm.toml`, and if `start` is inside an enclosing repo's `peerswarm.state/peers/`
    /// peer worktree, binds to that outer repo root and shared DB.
    pub fn discover_from_dir(start: &Path) -> Result<Self> {
        let start = start.canonicalize().unwrap_or_else(|_| start.to_path_buf());
        let mut candidates: Vec<PathBuf> = Vec::new();
        let mut cur = start.as_path();
        loop {
            let cfg = cur.join(CONFIG_FILENAME);
            if cfg.is_file() {
                candidates.push(cur.to_path_buf());
            }
            match cur.parent() {
                Some(p) => cur = p,
                None => break,
            }
        }

        // Only walk above a local peerswarm.toml when `start` is inside an enclosing repo's
        // `peerswarm.state/peers/` worktree (never hijack standalone scratch dirs under `work/`).
        let repo_root = if let Some(outer) = candidates.iter().rev().find(|root| {
            if let Ok(text) = std::fs::read_to_string(root.join(CONFIG_FILENAME)) {
                if let Ok(cfg) = toml::from_str::<Config>(&text) {
                    let peers_dir = resolve_state_dir(root, &cfg.project.state_dir).join("peers");
                    return start.starts_with(&peers_dir);
                }
            }
            false
        }) {
            outer.clone()
        } else if let Some(inner) = candidates.first() {
            inner.clone()
        } else if let Some(common_root) = git_main_worktree_root(&start) {
            if common_root.join(CONFIG_FILENAME).is_file() {
                common_root
            } else {
                bail!(
                    "could not find {} in {} or any parent directory (set --root or PEERSWARM_ROOT)",
                    CONFIG_FILENAME,
                    start.display()
                );
            }
        } else {
            bail!(
                "could not find {} in {} or any parent directory (set --root or PEERSWARM_ROOT)",
                CONFIG_FILENAME,
                start.display()
            );
        };

        Self::load_from_root(repo_root)
    }

    pub fn load_from_root(repo_root: PathBuf) -> Result<Self> {
        Self::load_from_root_with_state_dir(repo_root, None)
    }

    pub fn load_from_root_with_state_dir(
        repo_root: PathBuf,
        explicit_state_dir: Option<PathBuf>,
    ) -> Result<Self> {
        let config_path = repo_root.join(CONFIG_FILENAME);
        let raw = std::fs::read_to_string(&config_path)
            .with_context(|| format!("failed reading {}", config_path.display()))?;
        let config: Config = toml::from_str(&raw)
            .with_context(|| format!("failed parsing {}", config_path.display()))?;
        validate_config(&config)?;

        let canonical_state_dir = resolve_state_dir(&repo_root, &config.project.state_dir);
        let state_dir = if let Some(explicit) = explicit_state_dir {
            explicit
        } else if let Ok(env_state) = std::env::var("PEERSWARM_STATE_DIR") {
            let trimmed = env_state.trim();
            if !trimmed.is_empty() {
                if is_test_env_isolation_active()
                    && Path::new(trimmed)
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    bail!(
                        "refusing PEERSWARM_STATE_DIR='{}': parent-traversal ('..') is forbidden under test isolation (Item #72)",
                        trimmed
                    );
                }
                resolve_state_dir(&repo_root, trimmed)
            } else {
                canonical_state_dir.clone()
            }
        } else {
            canonical_state_dir.clone()
        };
        let peers_dir = state_dir.join("peers");
        let caches_dir = resolve_caches_dir(&state_dir, &config.caches.subdir);
        let work_dir = state_dir.join("work");
        let data_dir = work_dir.join("data");
        let db_path = work_dir.join("peerswarm.db");
        let sessions_path = work_dir.join("sessions.json");
        let swarm_log_path = work_dir.join("swarm.log");

        // Defense-in-depth (Item #72 / Review #172 / Review #178 `[I1]`): under test isolation,
        // bind `state_dir`, `work_dir`, AND `db_path` to the SAME verified private `0700` test
        // root as `repo_root` (rejecting `..`, symlinks/dangling symlinks, and cross-root escapes)
        // BEFORE reading host.toml or opening the DB!
        ensure_test_workspace_paths_isolated(&repo_root, &state_dir, &work_dir, &db_path)?;

        let (host_role, canonical_host_name, coordinator_host) =
            resolve_host_role(&config, &canonical_state_dir, &state_dir, true)?;

        Ok(Self {
            repo_root,
            config_path,
            config,
            host_role,
            canonical_host_name,
            coordinator_host,
            state_dir,
            peers_dir,
            caches_dir,
            work_dir,
            data_dir,
            db_path,
            sessions_path,
            swarm_log_path,
        })
    }

    pub fn is_worker(&self) -> bool {
        self.host_role == HostRole::Worker
    }

    /// Normalize a hostname (short name / FQDN) through `telemetry.host_aliases`
    /// (e.g., WSL2 `oliver` -> `maxq`).
    pub fn canonicalize_host_name(&self, raw: &str) -> String {
        canonicalize_host_alias(&self.config, raw)
    }

    /// True when `raw` names the machine this process runs on: `local`/`localhost`, this host's
    /// canonical name (`host.toml` `host_name` or the OS hostname, through `telemetry.host_aliases`),
    /// or the name `telemetry.host_aliases.local` gives this coordinator.
    pub fn is_this_host(&self, raw: &str) -> bool {
        let canon = self.canonicalize_host_name(raw);
        if canon.is_empty() {
            return false;
        }
        if canon == "local" || canon == "localhost" {
            return true;
        }
        if self.canonical_host_name.as_deref() == Some(canon.as_str()) {
            return true;
        }
        let local_alias = self.canonicalize_host_name("local");
        !self.is_worker() && local_alias != "local" && local_alias == canon
    }

    pub fn coordinator_host_label(&self) -> &str {
        self.coordinator_host
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("the coordinator host")
    }

    pub fn ensure_coordinator(&self, action: &str) -> Result<()> {
        if self.is_worker() {
            bail!(
                "this host is a PeerSwarm worker; run coordinator commands on {} (refused: {})",
                self.coordinator_host_label(),
                action
            );
        }
        Ok(())
    }

    pub fn tmux_session_for(&self, peer_id: &str) -> (String, Option<String>) {
        let base = self
            .config
            .tmux
            .session_name
            .clone()
            .unwrap_or_else(|| format!("peerswarm-{}", sanitize_tmux_name(&self.config.project.name)));
        if self.config.tmux.layout == "sessions" {
            (format!("{base}-{}", sanitize_tmux_name(peer_id)), None)
        } else {
            (base, Some(sanitize_tmux_name(peer_id)))
        }
    }

    pub fn tmux_target_for(&self, peer_id: &str) -> String {
        let (sess, win) = self.tmux_session_for(peer_id);
        match win {
            Some(w) => format!("{sess}:{w}"),
            None => sess,
        }
    }

    pub fn dashboard_tmux_session(&self) -> (String, Option<String>) {
        let base = self
            .config
            .tmux
            .session_name
            .clone()
            .unwrap_or_else(|| format!("peerswarm-{}", sanitize_tmux_name(&self.config.project.name)));
        let win = sanitize_tmux_name(&self.config.dashboard.window_name);
        if self.config.tmux.layout == "sessions" {
            (format!("{base}-{win}"), None)
        } else {
            (base, Some(win))
        }
    }

    pub fn dashboard_tmux_target(&self) -> String {
        let (sess, win) = self.dashboard_tmux_session();
        match win {
            Some(w) => format!("{sess}:{w}"),
            None => sess,
        }
    }

    pub fn peer_main_worktree(&self, peer_id: &str) -> PathBuf {
        self.peers_dir.join(peer_id).join("main")
    }

    pub fn peer_tasks_dir(&self, peer_id: &str) -> PathBuf {
        self.peers_dir.join(peer_id).join("tasks")
    }

    pub fn config_pools_active(&self) -> bool {
        self.config.resources.config_pools_active()
    }

    pub fn allocatable_pool(&self, name: &str) -> Option<&ResourcePoolDef> {
        self.config
            .resources
            .pools
            .get(name)
            .filter(|p| p.allocatable)
    }

    pub fn allocatable_pools(&self) -> impl Iterator<Item = (&String, &ResourcePoolDef)> {
        self.config
            .resources
            .pools
            .iter()
            .filter(|(_, p)| p.allocatable)
    }

    pub fn pool_for_member(&self, member: &str) -> Option<(&str, &ResourcePoolDef)> {
        self.allocatable_pools()
            .find(|(_, p)| p.members.iter().any(|m| m == member))
            .map(|(name, p)| (name.as_str(), p))
    }

    pub fn pool_member_for_companion(
        &self,
        companion: &str,
    ) -> Option<(&str, &ResourcePoolDef, &str)> {
        for (pool_name, pool) in self.allocatable_pools() {
            for (member, comps) in &pool.member_companions {
                if comps.iter().any(|c| c == companion) {
                    return Some((pool_name.as_str(), pool, member.as_str()));
                }
            }
        }
        None
    }

    /// If `concrete` is either a member of an allocatable pool OR a companion of a member in an
    /// allocatable pool, returns `(pool_name, pool_def, owner_member)`.
    pub fn pool_owning_resource(
        &self,
        concrete: &str,
    ) -> Option<(&str, &ResourcePoolDef, &str)> {
        if let Some((pool_name, pool)) = self.pool_for_member(concrete) {
            if let Some(member) = pool.members.iter().find(|m| m.as_str() == concrete) {
                return Some((pool_name, pool, member.as_str()));
            }
        }
        self.pool_member_for_companion(concrete)
    }

    pub fn resource_order_pos(&self, name: &str) -> usize {
        self.config
            .resources
            .order
            .iter()
            .position(|o| o == name)
            .unwrap_or(usize::MAX)
    }

    /// Sort concrete lock names in canonical `[resources].order` (with lexicographical tie-break).
    pub fn sort_concrete_resources(&self, names: &mut [String]) {
        names.sort_by(|a, b| {
            self.resource_order_pos(a)
                .cmp(&self.resource_order_pos(b))
                .then_with(|| a.cmp(b))
        });
    }

    /// Leniently split stored `resource_tickets.resources_json` tokens into concrete names and
    /// `<pool>:<N>` counts without failing on legacy/removed definitions.
    pub fn parse_ticket_tokens(&self, tokens: &[String]) -> (Vec<String>, BTreeMap<String, usize>) {
        let mut concrete = Vec::new();
        let mut pool_counts = BTreeMap::new();
        for tok in tokens {
            let trimmed = tok.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some((pool, count)) = parse_pool_count_token(trimmed) {
                *pool_counts.entry(pool.to_string()).or_insert(0) += count;
            } else if !concrete.iter().any(|c| c == trimmed) {
                concrete.push(trimmed.to_string());
            }
        }
        (concrete, pool_counts)
    }

    pub fn parse_resource_request(&self, names: &[String]) -> Result<ParsedResourceRequest> {
        let mut concrete: Vec<String> = Vec::new();
        let mut pool_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut legacy_bare_aliases: Vec<String> = Vec::new();

        for raw in names {
            let trimmed = raw.trim();
            let clean = if trimmed.contains(':') {
                trimmed.to_string()
            } else {
                trimmed.trim_end_matches(".lock").to_string()
            };
            if clean.is_empty() {
                continue;
            }
            if clean.contains(':') {
                let Some((pool_raw, count_raw)) = clean.split_once(':') else {
                    bail!("malformed resource pool request '{}'", clean);
                };
                if pool_raw.is_empty()
                    || count_raw.is_empty()
                    || count_raw.contains(':')
                    || !count_raw.bytes().all(|b| b.is_ascii_digit())
                {
                    bail!(
                        "malformed counted pool request '{}' (expected '<pool>:<N>' with integer N >= 1)",
                        clean
                    );
                }
                let count: usize = count_raw.parse().with_context(|| {
                    format!(
                        "malformed counted pool request '{}' (expected '<pool>:<N>' with integer N >= 1)",
                        clean
                    )
                })?;
                if count == 0 {
                    bail!(
                        "invalid counted pool request '{}': count N must be >= 1",
                        clean
                    );
                }
                let Some(pool) = self.config.resources.pools.get(pool_raw) else {
                    bail!(
                        "unknown allocatable resource pool '{}' in '{}' (check [resources.pools] in {})",
                        pool_raw,
                        clean,
                        CONFIG_FILENAME
                    );
                };
                if !pool.allocatable {
                    bail!(
                        "resource pool '{}' is not allocatable (set allocatable = true under [resources.pools.{}] in {})",
                        pool_raw,
                        pool_raw,
                        CONFIG_FILENAME
                    );
                }
                if pool_counts.contains_key(pool_raw) {
                    bail!(
                        "duplicate pool request for '{}' (combine counts into a single '{}:<N>' token)",
                        pool_raw,
                        pool_raw
                    );
                }
                pool_counts.insert(pool_raw.to_string(), count);
                continue;
            }

            if let Some(pool) = self.allocatable_pool(&clean) {
                if !pool.legacy_bare_members.is_empty() {
                    if !legacy_bare_aliases.contains(&clean) {
                        legacy_bare_aliases.push(clean.clone());
                    }
                    for m in &pool.legacy_bare_members {
                        if !concrete.contains(m) {
                            concrete.push(m.clone());
                        }
                    }
                    continue;
                }
                bail!(
                    "bare allocatable pool '{}' is not allowed; specify a count (e.g. '{}:1') or concrete member(s) [{}]",
                    clean,
                    clean,
                    pool.members.join(", ")
                );
            }
            let is_concrete_defined = self.config.resources.definitions.contains_key(&clean)
                || self.config.resources.order.contains(&clean);
            if !self.config.resources.definitions.is_empty() && !is_concrete_defined {
                bail!(
                    "unknown resource '{}' (check [resources] in {})",
                    clean,
                    CONFIG_FILENAME
                );
            }
            if !concrete.contains(&clean) {
                concrete.push(clean);
            }
        }

        if concrete.is_empty() && pool_counts.is_empty() {
            bail!("at least one resource lock must be specified");
        }

        for alias in &legacy_bare_aliases {
            if let Some(&cnt) = pool_counts.get(alias) {
                bail!(
                    "cannot combine legacy bare pool alias '{}' with counted request '{}:{}'",
                    alias,
                    alias,
                    cnt
                );
            }
        }

        for (pool_name, &count) in &pool_counts {
            let pool = self
                .allocatable_pool(pool_name)
                .expect("validated allocatable pool");
            let pinned_in_pool: usize = pool
                .members
                .iter()
                .filter(|m| {
                    concrete.iter().any(|c| c == *m)
                        || pool
                            .member_companions
                            .get(*m)
                            .is_some_and(|comps| comps.iter().any(|comp| concrete.contains(comp)))
                })
                .count();
            if pinned_in_pool.saturating_add(count) > pool.members.len() {
                bail!(
                    "request requires {} member(s) from pool '{}' ({} pinned + {} counted), but pool '{}' only has {} configured member(s)",
                    pinned_in_pool.saturating_add(count),
                    pool_name,
                    pinned_in_pool,
                    count,
                    pool_name,
                    pool.members.len()
                );
            }
        }

        self.sort_concrete_resources(&mut concrete);
        legacy_bare_aliases.sort();

        let mut canonical_tokens = concrete.clone();
        let mut pool_entries: Vec<(&String, usize)> =
            pool_counts.iter().map(|(k, &v)| (k, v)).collect();
        pool_entries.sort_by(|(a, _), (b, _)| {
            let pos_a = self
                .allocatable_pool(a)
                .and_then(|p| p.members.iter().map(|m| self.resource_order_pos(m)).min())
                .unwrap_or(usize::MAX);
            let pos_b = self
                .allocatable_pool(b)
                .and_then(|p| p.members.iter().map(|m| self.resource_order_pos(m)).min())
                .unwrap_or(usize::MAX);
            pos_a.cmp(&pos_b).then_with(|| a.cmp(b))
        });
        for (pool_name, count) in pool_entries {
            canonical_tokens.push(format!("{pool_name}:{count}"));
        }

        Ok(ParsedResourceRequest {
            concrete,
            pool_counts,
            canonical_tokens,
            legacy_bare_aliases,
        })
    }

    pub fn canonicalize_resources(&self, names: &[String]) -> Result<Vec<String>> {
        Ok(self.parse_resource_request(names)?.canonical_tokens)
    }

    pub fn resource_capacity(&self, name: &str) -> usize {
        self.config
            .resources
            .definitions
            .get(name)
            .map(|d| d.capacity.max(1))
            .unwrap_or(1)
    }
}

fn resolve_state_dir(repo_root: &Path, raw: &str) -> PathBuf {
    if raw.starts_with('/') {
        PathBuf::from(raw)
    } else if let Some(rest) = raw.strip_prefix("~/") {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/root".to_string());
        PathBuf::from(home).join(rest)
    } else {
        repo_root.join(raw)
    }
}

fn resolve_caches_dir(state_dir: &Path, subdir: &str) -> PathBuf {
    let trimmed = subdir.trim();
    if trimmed.is_empty() {
        state_dir.join("caches")
    } else if trimmed.starts_with('/') {
        PathBuf::from(trimmed)
    } else {
        state_dir.join(trimmed)
    }
}

/// Normalize `path` by resolving `.` / `..` lexically and canonicalizing the deepest existing
/// ancestor so both `..` traversal (`caches/../work/...`) and symlink escapes out of `caches/`
/// are defeated even when leaf directories/files do not exist yet.
fn canonicalize_deepest_existing(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    if let Ok(canon) = abs.canonicalize() {
        return canon;
    }
    let mut lex = PathBuf::new();
    for comp in abs.components() {
        match comp {
            std::path::Component::Prefix(p) => lex.push(p.as_os_str()),
            std::path::Component::RootDir => lex.push(comp.as_os_str()),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                lex.pop();
            }
            std::path::Component::Normal(seg) => lex.push(seg),
        }
    }
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = lex.as_path();
    loop {
        if cur.exists() {
            if let Ok(mut base) = cur.canonicalize() {
                for seg in tail.into_iter().rev() {
                    base.push(seg);
                }
                return base;
            }
            break;
        }
        match (cur.file_name(), cur.parent()) {
            (Some(name), Some(parent)) => {
                tail.push(name.to_os_string());
                cur = parent;
            }
            _ => break,
        }
    }
    lex
}

/// Returns `true` iff `candidate` resolves strictly inside `caches_dir` (never equal to
/// `caches_dir` itself, and never via `..` traversal or symlink escape).
fn is_strictly_inside_caches_dir(candidate: &Path, caches_dir: &Path) -> bool {
    let c_cand = canonicalize_deepest_existing(candidate);
    let c_caches = canonicalize_deepest_existing(caches_dir);
    c_cand != c_caches && c_cand.starts_with(&c_caches)
}

fn validate_config(cfg: &Config) -> Result<()> {
    let storage = &cfg.alerts.storage;
    if storage.default_gib == 0 || storage.host_gib.values().chain(storage.mount_gib.values().flat_map(|m| m.values())).any(|gib| *gib == 0) {
        bail!("[alerts.storage] free space thresholds must be positive");
    }
    for host in storage.host_gib.keys().chain(storage.mount_gib.keys()) {
        if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c.is_control() || c == ':')
            || canonicalize_host_alias(cfg, host) != *host
        {
            bail!("[alerts.storage] expected a canonical host name, got {host:?}");
        }
    }
    for mount in storage.mount_gib.values().flat_map(|m| m.keys()) {
        if !crate::storage::valid_mount(mount) {
            bail!("[alerts.storage] invalid mount {mount:?}");
        }
    }

    if cfg.project.name.trim().is_empty() {
        bail!("project.name must not be empty");
    }
    if cfg.peers.is_empty() {
        bail!("at least one [peers.<id>] entry is required");
    }
    if !cfg.peers.contains_key(&cfg.project.master) {
        bail!(
            "project.master '{}' is not defined in [peers.*]",
            cfg.project.master
        );
    }
    for (id, peer) in &cfg.peers {
        if !matches!(peer.cli.as_str(), "agy" | "claude" | "codex" | "grok" | "custom") {
            bail!(
                "peer '{}' has unsupported cli '{}' (expected agy, claude, codex, grok, or custom)",
                id,
                peer.cli
            );
        }
        for tier in &peer.supported_tiers {
            let norm = tier.trim().to_ascii_lowercase();
            if !matches!(norm.as_str(), "fast" | "standard" | "premium") {
                bail!(
                    "peer '{}' has unsupported supported_tiers entry '{}' (expected fast, standard, or premium)",
                    id,
                    tier
                );
            }
        }
    }
    if cfg.colab.absent_recheck_delay_secs < MIN_COLAB_ABSENT_RECHECK_DELAY_SECS {
        bail!(
            "colab.absent_recheck_delay_secs ({}) must be at least {} seconds to lower late-start race risk",
            cfg.colab.absent_recheck_delay_secs,
            MIN_COLAB_ABSENT_RECHECK_DELAY_SECS
        );
    }
    let mut seen_remote_hosts = std::collections::BTreeSet::new();
    for rh in &cfg.remote_hosts {
        let host = rh.host.trim();
        if host.is_empty() || host != rh.host {
            bail!(
                "[[remote_hosts]] host {:?} must be non-empty with no leading/trailing whitespace",
                rh.host
            );
        }
        if !seen_remote_hosts.insert(host.to_string()) {
            bail!(
                "[[remote_hosts]] defines duplicate host entry {:?}",
                rh.host
            );
        }
        if let Some(ref bin) = rh.peerswarm_bin {
            if bin.trim().is_empty() || bin != bin.trim() {
                bail!(
                    "[[remote_hosts]] host '{}' has invalid peerswarm_bin {:?}: must be non-empty with no leading/trailing whitespace",
                    rh.host,
                    bin
                );
            }
            if bin.chars().any(|c| c.is_control()) {
                bail!(
                    "[[remote_hosts]] host '{}' has invalid peerswarm_bin: control characters are not allowed",
                    rh.host
                );
            }
            let valid_prefix = bin.starts_with('/')
                || (bin.starts_with("~/") && bin.len() > 2);
            if !valid_prefix {
                bail!(
                    "[[remote_hosts]] host '{}' has invalid peerswarm_bin {:?}: relative paths are rejected (must start with '/' or '~/')",
                    rh.host,
                    bin
                );
            }
        }
    }
    validate_resources_config(&cfg.resources)?;
    Ok(())
}

fn is_valid_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn validate_resources_config(res: &ResourcesConfig) -> Result<()> {
    let mut claimed_concrete: BTreeMap<String, String> = BTreeMap::new();
    for (pool_name, pool) in &res.pools {
        if !pool.allocatable {
            continue;
        }
        let trimmed_pool = pool_name.trim();
        if trimmed_pool.is_empty() || trimmed_pool != pool_name || trimmed_pool.contains(':') {
            bail!(
                "[resources.pools.{}] has invalid allocatable pool name {:?} (must be non-empty without ':' or surrounding whitespace)",
                pool_name,
                pool_name
            );
        }
        if res.definitions.contains_key(pool_name) {
            bail!(
                "allocatable pool '{}' collides with concrete [resources.definitions.{}] (remove the concrete definition or use legacy_bare_members on the pool)",
                pool_name,
                pool_name
            );
        }
        if res.order.iter().any(|o| o == pool_name) {
            bail!(
                "allocatable pool '{}' must not appear in [resources].order (list concrete members instead)",
                pool_name
            );
        }
        if pool.members.is_empty() {
            bail!(
                "allocatable pool '{}' must define at least one member in `members`",
                pool_name
            );
        }
        if let Some(ref env_name) = pool.export_env {
            if !is_valid_env_var_name(env_name) {
                bail!(
                    "allocatable pool '{}' has invalid export_env {:?} (must be a valid shell identifier)",
                    pool_name,
                    env_name
                );
            }
        }
        if let Some(ref env_name) = pool.export_locks_env {
            if !is_valid_env_var_name(env_name) {
                bail!(
                    "allocatable pool '{}' has invalid export_locks_env {:?} (must be a valid shell identifier)",
                    pool_name,
                    env_name
                );
            }
        }
        let mut seen_members = std::collections::BTreeSet::new();
        for m in &pool.members {
            if m.trim().is_empty() || m != m.trim() || m.contains(':') {
                bail!(
                    "allocatable pool '{}' has invalid member name {:?}",
                    pool_name,
                    m
                );
            }
            if !seen_members.insert(m.clone()) {
                bail!(
                    "allocatable pool '{}' lists duplicate member '{}'",
                    pool_name,
                    m
                );
            }
            if !res.definitions.contains_key(m) {
                bail!(
                    "allocatable pool '{}' references undefined member '{}' (missing [resources.definitions.{}])",
                    pool_name,
                    m,
                    m
                );
            }
            if let Some(prev) = claimed_concrete.insert(m.clone(), format!("pool '{pool_name}' member")) {
                bail!(
                    "concrete resource '{}' is claimed by both {} and pool '{}' member (allocatable pools must be disjoint)",
                    m,
                    prev,
                    pool_name
                );
            }
        }
        for (owner_member, companions) in &pool.member_companions {
            if !seen_members.contains(owner_member) {
                bail!(
                    "allocatable pool '{}' member_companions key '{}' is not in pool.members",
                    pool_name,
                    owner_member
                );
            }
            let mut seen_comps = std::collections::BTreeSet::new();
            for comp in companions {
                if comp.trim().is_empty() || comp != comp.trim() || comp.contains(':') {
                    bail!(
                        "allocatable pool '{}' member '{}' has invalid companion {:?}",
                        pool_name,
                        owner_member,
                        comp
                    );
                }
                if !seen_comps.insert(comp.clone()) {
                    bail!(
                        "allocatable pool '{}' member '{}' lists duplicate companion '{}'",
                        pool_name,
                        owner_member,
                        comp
                    );
                }
                if !res.definitions.contains_key(comp) {
                    bail!(
                        "allocatable pool '{}' member '{}' references undefined companion '{}' (missing [resources.definitions.{}])",
                        pool_name,
                        owner_member,
                        comp,
                        comp
                    );
                }
                if let Some(prev) = claimed_concrete.insert(
                    comp.clone(),
                    format!("pool '{pool_name}' companion of '{owner_member}'"),
                ) {
                    bail!(
                        "concrete resource '{}' is claimed by both {} and pool '{}' companion of '{}' (allocatable pool members and companions must be disjoint)",
                        comp,
                        prev,
                        pool_name,
                        owner_member
                    );
                }
            }
        }
        let mut seen_legacy = std::collections::BTreeSet::new();
        for lm in &pool.legacy_bare_members {
            if !seen_legacy.insert(lm.clone()) {
                bail!(
                    "allocatable pool '{}' lists duplicate legacy_bare_members entry '{}'",
                    pool_name,
                    lm
                );
            }
            if !seen_members.contains(lm) {
                bail!(
                    "allocatable pool '{}' legacy_bare_members entry '{}' is not in pool.members",
                    pool_name,
                    lm
                );
            }
        }
    }
    Ok(())
}

pub fn sanitize_tmux_name(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn git_main_worktree_root(dir: &Path) -> Option<PathBuf> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let common = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let common_path = if Path::new(&common).is_absolute() {
        PathBuf::from(common)
    } else {
        dir.join(common)
    };
    let canonical = common_path.canonicalize().ok()?;
    // If common dir is `<repo>/.git`, return `<repo>`
    if canonical.file_name().and_then(|n| n.to_str()) == Some(".git") {
        canonical.parent().map(|p| p.to_path_buf())
    } else {
        None
    }
}

pub fn short_hostname(raw: &str) -> String {
    raw.trim()
        .split('.')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

pub fn local_hostname_short() -> Option<String> {
    let mut buf = [0u8; 256];
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if rc == 0 {
        let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        let raw = String::from_utf8_lossy(&buf[..len]);
        let short = short_hostname(&raw);
        if !short.is_empty() {
            return Some(short);
        }
    }
    if let Ok(raw) = std::fs::read_to_string("/etc/hostname") {
        let short = short_hostname(&raw);
        if !short.is_empty() {
            return Some(short);
        }
    }
    if let Ok(raw) = std::env::var("HOSTNAME") {
        let short = short_hostname(&raw);
        if !short.is_empty() {
            return Some(short);
        }
    }
    None
}

fn parse_host_role(raw: &str, source: &str) -> Result<HostRole> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "coordinator" => Ok(HostRole::Coordinator),
        "worker" => Ok(HostRole::Worker),
        other => bail!(
            "invalid host_role '{}' from {} (expected 'coordinator' or 'worker')",
            other,
            source
        ),
    }
}

/// Read and parse optional `<state_dir>/host.toml`. Fails closed on unreadable or malformed TOML.
pub fn load_host_local_config(state_dir: &Path) -> Result<Option<(HostLocalConfig, PathBuf)>> {
    let host_toml_path = state_dir.join(HOST_CONFIG_FILENAME);
    if !host_toml_path.is_file() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(&host_toml_path)
        .with_context(|| format!("failed reading {}", host_toml_path.display()))?;
    let parsed: HostLocalConfig = toml::from_str(&raw)
        .with_context(|| format!("failed parsing {}", host_toml_path.display()))?;
    Ok(Some((parsed, host_toml_path)))
}

/// Inspect `<state_dir>/host.toml` directly (used by the DB-opening guard in `db.rs`).
pub fn host_local_role_from_state_dir(state_dir: &Path) -> Result<Option<(HostRole, Option<String>)>> {
    let Some((cfg, path)) = load_host_local_config(state_dir)? else {
        return Ok(None);
    };
    let coord = cfg
        .coordinator_host
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref role_str) = cfg.host_role {
        if !role_str.trim().is_empty() {
            let role = parse_host_role(role_str, &path.display().to_string())?;
            return Ok(Some((role, coord)));
        }
    }
    Ok(None)
}

pub fn canonicalize_host_alias(config: &Config, raw: &str) -> String {
    let short = short_hostname(raw);
    if short.is_empty() {
        return short;
    }
    for (alias, target) in &config.telemetry.host_aliases {
        if short_hostname(alias) == short {
            let mapped = short_hostname(target);
            if !mapped.is_empty() {
                return mapped;
            }
        }
    }
    short
}

/// Resolve host-local role without ever storing `host_role` in tracked `peerswarm.toml`:
/// 1. If `allow_caches_scratch` is true and `effective_state_dir` resolves strictly inside
///    `<canonical_state_dir>/caches/` (e.g. pytest / `cpu-gate` scratch roots under an asserted
///    build-filesystem `TMPDIR`), treat it as an isolated scratch root: do NOT inherit the
///    enclosing worker state dir's `host.toml` or `coordinator_host`, while still respecting any
///    `host.toml` explicitly placed inside `effective_state_dir` itself and `PEERSWARM_HOST_ROLE`.
/// 2. Otherwise establish canonical host-local identity from `<canonical_state_dir>/host.toml`
///    (independent of any non-caches `PEERSWARM_STATE_DIR` override) and `coordinator_host` vs
///    canonical local host identity (`host.toml` `host_name` -> `telemetry.host_aliases` ->
///    `gethostname()`). If a task-level `<state_dir>/host.toml` additionally declares `worker`,
///    restrict further.
/// 3. Apply `PEERSWARM_HOST_ROLE` env var:
///    - `"worker"` may restrict a coordinator process into worker mode (e.g. remote jobs / tests).
///    - `"coordinator"` MUST NEVER escalate a host marked as `worker` by canonical host-local
///      configuration or `coordinator_host` mismatch (fails closed).
/// 4. Default (no `host.toml`, no `coordinator_host`, no env): `Coordinator`.
fn resolve_host_role(
    config: &Config,
    canonical_state_dir: &Path,
    effective_state_dir: &Path,
    allow_caches_scratch: bool,
) -> Result<(HostRole, Option<String>, Option<String>)> {
    let canonical_caches_dir = resolve_caches_dir(canonical_state_dir, &config.caches.subdir);
    let is_scratch_in_caches = allow_caches_scratch
        && is_strictly_inside_caches_dir(effective_state_dir, &canonical_caches_dir);

    let (canonical_local, override_local) = if is_scratch_in_caches {
        (load_host_local_config(effective_state_dir)?, None)
    } else {
        let cl = load_host_local_config(canonical_state_dir)?;
        let ol = if effective_state_dir != canonical_state_dir {
            load_host_local_config(effective_state_dir)?
        } else {
            None
        };
        (cl, ol)
    };

    // Canonical local host identity comes ONLY from canonical host.toml `host_name` or OS
    // hostname mapped through tracked `telemetry.host_aliases` (never overridable by env vars).
    let canonical_host_name = canonical_local
        .as_ref()
        .and_then(|(h, _)| h.host_name.as_deref())
        .map(|s| canonicalize_host_alias(config, s))
        .filter(|s| !s.is_empty())
        .or_else(|| {
            local_hostname_short()
                .map(|os| canonicalize_host_alias(config, &os))
                .filter(|s| !s.is_empty())
        });

    // Tracked repo `coordinator_host` applies to the enclosing repo, NOT to isolated scratch
    // state dirs under `<canonical_state_dir>/caches/`.
    let coordinator_host = if is_scratch_in_caches {
        canonical_local
            .as_ref()
            .and_then(|(h, _)| h.coordinator_host.as_deref())
    } else {
        canonical_local
            .as_ref()
            .and_then(|(h, _)| h.coordinator_host.as_deref())
            .or(config.swarm.coordinator_host.as_deref())
            .or(config.project.coordinator_host.as_deref())
            .or_else(|| {
                override_local
                    .as_ref()
                    .and_then(|(h, _)| h.coordinator_host.as_deref())
            })
    }
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .map(str::to_string);

    // 1. Canonical host-local identity (cannot be bypassed by PEERSWARM_STATE_DIR)
    let mut intrinsic_role = HostRole::Coordinator;
    let mut intrinsic_source: Option<String> = None;

    if let Some((ref local_cfg, ref path)) = canonical_local {
        if let Some(ref role_str) = local_cfg.host_role {
            if !role_str.trim().is_empty() {
                intrinsic_role = parse_host_role(role_str, &path.display().to_string())?;
                intrinsic_source = Some(path.display().to_string());
            }
        }
    }

    // If canonical host.toml did not explicitly declare host_role, check coordinator_host vs hostname
    if intrinsic_source.is_none() {
        if let Some(ref coord) = coordinator_host {
            let expected = canonicalize_host_alias(config, coord);
            if !expected.is_empty() {
                match canonical_host_name.as_deref() {
                    Some(actual) if actual == expected => {
                        intrinsic_role = HostRole::Coordinator;
                    }
                    actual => {
                        intrinsic_role = HostRole::Worker;
                        intrinsic_source = Some(format!(
                            "coordinator_host '{}' != local host '{}'",
                            coord,
                            actual.unwrap_or("<unknown>")
                        ));
                    }
                }
            }
        }
    }

    // Also inspect override state_dir's host.toml strictly monotonically (may restrict to worker,
    // never weaken a canonical worker to coordinator).
    if let Some((ref ov_cfg, ref ov_path)) = override_local {
        if let Some(ref role_str) = ov_cfg.host_role {
            if !role_str.trim().is_empty() {
                let ov_role = parse_host_role(role_str, &ov_path.display().to_string())?;
                if ov_role == HostRole::Worker {
                    intrinsic_role = HostRole::Worker;
                    if intrinsic_source.is_none() {
                        intrinsic_source = Some(ov_path.display().to_string());
                    }
                }
            }
        }
    }

    // 2. Apply PEERSWARM_HOST_ROLE env var (restriction-only; never escalates worker -> coordinator)
    if let Ok(env_role) = std::env::var("PEERSWARM_HOST_ROLE") {
        if !env_role.trim().is_empty() {
            let requested = parse_host_role(&env_role, "PEERSWARM_HOST_ROLE")?;
            match (intrinsic_role, requested) {
                (HostRole::Worker, HostRole::Coordinator) => {
                    bail!(
                        "refusing PEERSWARM_HOST_ROLE=coordinator: host-local configuration ({}) marks this host as a PeerSwarm worker; run coordinator commands on {}",
                        intrinsic_source.as_deref().unwrap_or("host.toml"),
                        coordinator_host.as_deref().unwrap_or("the coordinator host")
                    );
                }
                (_, HostRole::Worker) => {
                    return Ok((HostRole::Worker, canonical_host_name, coordinator_host));
                }
                (HostRole::Coordinator, HostRole::Coordinator) => {
                    return Ok((HostRole::Coordinator, canonical_host_name, coordinator_host));
                }
            }
        }
    }

    Ok((intrinsic_role, canonical_host_name, coordinator_host))
}

/// Enforce canonical worker DB refusal at ANY database-opening boundary (`db::open_db` and
/// `db::open_workspace_db`), evaluating the exact same canonical host-local identity
/// (`<canonical_state_dir>/host.toml`, tracked `peerswarm.toml` `coordinator_host` vs canonical
/// local hostname/aliases, and `PEERSWARM_HOST_ROLE`), while treating paths strictly inside an
/// enclosing state dir's `caches/` subtree (after canonicalization / `..` normalization) as
/// isolated scratch roots that do NOT inherit the enclosing worker's `host.toml`.
pub fn ensure_not_worker_for_db_path(path: &Path) -> Result<()> {
    if let Ok(env_role) = std::env::var("PEERSWARM_HOST_ROLE") {
        if env_role.trim().eq_ignore_ascii_case("worker") {
            bail!(
                "this host is a PeerSwarm worker (PEERSWARM_HOST_ROLE=worker); refusing to open or create {}",
                path.display()
            );
        }
    }

    let norm_path = canonicalize_deepest_existing(path);

    // 1. Walk ancestors of the normalized DB path for owning `peerswarm.toml` and evaluate full
    //    canonical `resolve_host_role`, skipping any enclosing ancestor whose `caches/` subtree
    //    strictly contains `norm_path` (isolated scratch roots under `<state_dir>/caches/`).
    let mut raw_candidates: Vec<PathBuf> = Vec::new();
    let mut cur = norm_path.parent();
    while let Some(dir) = cur {
        if dir.join(CONFIG_FILENAME).is_file() {
            raw_candidates.push(dir.to_path_buf());
        }
        cur = dir.parent();
    }

    let mut candidates: Vec<PathBuf> = Vec::new();
    let mut excluded_enclosing_state_dirs: Vec<PathBuf> = Vec::new();
    for root in raw_candidates {
        let mut enclosed_in_caches = false;
        if let Ok(text) = std::fs::read_to_string(root.join(CONFIG_FILENAME)) {
            if let Ok(cfg) = toml::from_str::<Config>(&text) {
                let sd = resolve_state_dir(&root, &cfg.project.state_dir);
                let caches = resolve_caches_dir(&sd, &cfg.caches.subdir);
                if is_strictly_inside_caches_dir(&norm_path, &caches) {
                    enclosed_in_caches = true;
                    excluded_enclosing_state_dirs.push(canonicalize_deepest_existing(&sd));
                }
            }
        }
        if !enclosed_in_caches {
            candidates.push(root);
        }
    }

    let owning_root = if let Some(outer) = candidates.iter().rev().find(|root| {
        if let Ok(text) = std::fs::read_to_string(root.join(CONFIG_FILENAME)) {
            if let Ok(cfg) = toml::from_str::<Config>(&text) {
                let sd = canonicalize_deepest_existing(&resolve_state_dir(
                    root,
                    &cfg.project.state_dir,
                ));
                return norm_path.starts_with(&sd);
            }
        }
        false
    }) {
        Some(outer.clone())
    } else {
        candidates.first().cloned()
    };

    if let Some(repo_root) = owning_root {
        let cfg_path = repo_root.join(CONFIG_FILENAME);
        let raw = std::fs::read_to_string(&cfg_path)
            .with_context(|| format!("failed reading {}", cfg_path.display()))?;
        let config: Config = toml::from_str(&raw)
            .with_context(|| format!("failed parsing {}", cfg_path.display()))?;
        let canonical_state_dir = resolve_state_dir(&repo_root, &config.project.state_dir);
        let effective_state_dir = std::env::var("PEERSWARM_STATE_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| resolve_state_dir(&repo_root, s.trim()))
            .unwrap_or_else(|| canonical_state_dir.clone());
        // Never allow `PEERSWARM_STATE_DIR=<caches>/...` to exempt a DB path outside `caches/`!
        let (role, _, coord) =
            resolve_host_role(&config, &canonical_state_dir, &effective_state_dir, false)?;
        if role == HostRole::Worker {
            bail!(
                "this host is a PeerSwarm worker; run coordinator commands on {} (refusing to open or create {})",
                coord.as_deref().unwrap_or("the coordinator host"),
                path.display()
            );
        }
    }

    // 2. Also inspect up to 3 parent directories of `norm_path` directly for standalone `host.toml`
    //    (covers raw `open_db` on paths outside any repo root, e.g. custom state dirs or scratch
    //     state dirs that explicitly declare their own `host.toml`), stopping before any enclosing
    //    state dir whose `caches/` subtree strictly contains `norm_path`.
    let mut dir_cur = norm_path.parent();
    for _ in 0..3 {
        let Some(dir) = dir_cur else {
            break;
        };
        let norm_dir = canonicalize_deepest_existing(dir);
        if is_strictly_inside_caches_dir(&norm_path, &norm_dir.join("caches"))
            || excluded_enclosing_state_dirs.iter().any(|esd| *esd == norm_dir)
        {
            break;
        }
        if let Some((cfg, host_path)) = load_host_local_config(dir)? {
            let coord = cfg
                .coordinator_host
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut is_worker = false;
            if let Some(ref role_str) = cfg.host_role {
                if !role_str.trim().is_empty() {
                    if parse_host_role(role_str, &host_path.display().to_string())?
                        == HostRole::Worker
                    {
                        is_worker = true;
                    }
                }
            } else if let Some(c) = coord {
                let expected = short_hostname(c);
                let actual = cfg
                    .host_name
                    .as_deref()
                    .map(short_hostname)
                    .filter(|s| !s.is_empty())
                    .or_else(local_hostname_short);
                if !expected.is_empty() && actual.as_deref() != Some(expected.as_str()) {
                    is_worker = true;
                }
            }
            if is_worker {
                bail!(
                    "this host is a PeerSwarm worker; run coordinator commands on {} (refusing to open or create {})",
                    coord.unwrap_or("the coordinator host"),
                    path.display()
                );
            }
        }
        dir_cur = dir.parent();
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_worker_scratch_caches_exemption_and_fail_closed_invariants() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("cuteafd");
        let state = repo.join("peerswarm.state");
        std::fs::create_dir_all(state.join("work")).unwrap();
        std::fs::create_dir_all(state.join("caches/builds/task1/tmp/locks/work")).unwrap();
        std::fs::create_dir_all(state.join("caches/builds/task1/tmp/root/peerswarm.state/work"))
            .unwrap();
        std::fs::create_dir_all(state.join("peers/claude/tasks/t1/j1/peerswarm.state/work"))
            .unwrap();

        let repo_toml = r#"[project]
name = "cuteafd"
master = "agy"
coordinator_host = "definitely-remote-coord"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#;
        std::fs::write(repo.join("peerswarm.toml"), repo_toml).unwrap();
        std::fs::write(
            state.join("host.toml"),
            "host_role = \"worker\"\ncoordinator_host = \"raptor\"\n",
        )
        .unwrap();
        // Isolated scratch repo under caches/ with its own peerswarm.toml
        std::fs::write(
            state.join("caches/builds/task1/tmp/root/peerswarm.toml"),
            "[project]\nname = \"scratch\"\nmaster = \"agy\"\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini-4-neon-high\"\n",
        )
        .unwrap();
        // Synced worktree under peers/ also contains tracked peerswarm.toml
        std::fs::write(
            state.join("peers/claude/tasks/t1/j1/peerswarm.toml"),
            repo_toml,
        )
        .unwrap();

        // (a) Scratch DBs strictly inside `<worker_state_dir>/caches/` are ALLOWED!
        let scratch_locks_db = state.join("caches/builds/task1/tmp/locks/work/peerswarm.db");
        ensure_not_worker_for_db_path(&scratch_locks_db)
            .expect("scratch DB inside worker caches/ must be allowed");
        let scratch_root_db =
            state.join("caches/builds/task1/tmp/root/peerswarm.state/work/peerswarm.db");
        ensure_not_worker_for_db_path(&scratch_root_db)
            .expect("isolated scratch repo DB inside worker caches/ must be allowed");
        // Shallow scratch DB inside caches/ (within 3 parents of worker host.toml!) also allowed
        let shallow_scratch_db = state.join("caches/quick/peerswarm.db");
        ensure_not_worker_for_db_path(&shallow_scratch_db)
            .expect("shallow scratch DB inside worker caches/ must not hit enclosing host.toml");

        // (a2) Explicit host.toml INSIDE a scratch dir itself is still respected!
        let scratch_worker_dir = state.join("caches/builds/task1/tmp/explicit-worker");
        std::fs::create_dir_all(scratch_worker_dir.join("work")).unwrap();
        std::fs::write(
            scratch_worker_dir.join("host.toml"),
            "host_role = \"worker\"\ncoordinator_host = \"raptor\"\n",
        )
        .unwrap();
        assert!(
            ensure_not_worker_for_db_path(&scratch_worker_dir.join("work/peerswarm.db")).is_err(),
            "explicit host.toml inside scratch dir itself must still be honored"
        );

        // (b) Worker's real DB MUST STILL BE REFUSED!
        assert!(
            ensure_not_worker_for_db_path(&state.join("work/peerswarm.db")).is_err(),
            "worker state_dir/work/peerswarm.db must be refused"
        );

        // (c) `..` traversal escaping caches/ MUST STILL BE REFUSED!
        assert!(
            ensure_not_worker_for_db_path(&state.join("caches/../work/peerswarm.db")).is_err(),
            "caches/../work/peerswarm.db traversal must be refused"
        );

        // (c2) Symlink escaping caches/ -> work MUST STILL BE REFUSED!
        #[cfg(unix)]
        {
            let escape_link = state.join("caches/escape_to_work");
            std::os::unix::fs::symlink(state.join("work"), &escape_link).unwrap();
            assert!(
                ensure_not_worker_for_db_path(&escape_link.join("peerswarm.db")).is_err(),
                "symlink from caches/ into work/ must be refused"
            );
        }

        // (d) Synced worktree under `<worker_state_dir>/peers/...` MUST STILL BE REFUSED!
        assert!(
            ensure_not_worker_for_db_path(
                &state.join("peers/claude/tasks/t1/j1/peerswarm.state/work/peerswarm.db")
            )
            .is_err(),
            "synced worktree under peers/ must still be refused as worker"
        );

        // (e) `resolve_host_role` treats scratch effective_state_dir inside caches/ as Coordinator,
        //     but refuses `caches/../work` and real state_dir!
        let cfg: Config = toml::from_str(repo_toml).unwrap();
        let (r_scratch, _, _) = resolve_host_role(
            &cfg,
            &state,
            &state.join("caches/builds/task1/tmp/locks"),
            true,
        )
        .unwrap();
        assert_eq!(r_scratch, HostRole::Coordinator);

        let (r_real, _, _) = resolve_host_role(&cfg, &state, &state, true).unwrap();
        assert_eq!(r_real, HostRole::Worker);

        let (r_trav, _, _) =
            resolve_host_role(&cfg, &state, &state.join("caches/../work"), true).unwrap();
        assert_eq!(r_trav, HostRole::Worker);

        // And with `allow_caches_scratch = false` (used by `ensure_not_worker_for_db_path` for
        // non-caches DB paths), a `caches/` effective_state_dir NEVER exempts the enclosing worker!
        let (r_no_exempt, _, _) = resolve_host_role(
            &cfg,
            &state,
            &state.join("caches/builds/task1/tmp/locks"),
            false,
        )
        .unwrap();
        assert_eq!(r_no_exempt, HostRole::Worker);
    }

    #[test]
    fn test_peer_supported_tiers_defaults_and_validation() {
        let valid_toml = r#"
[project]
name = "tier-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "grok-4.7"
effort = "xhigh"
supported_tiers = ["fast"]

[peers.grok.tiers]
fast = "grok-4.7 (xhigh)"
"#;
        let cfg: Config = toml::from_str(valid_toml).unwrap();
        validate_config(&cfg).unwrap();

        let agy = &cfg.peers["agy"];
        assert!(agy.supports_tier("fast"));
        assert!(agy.supports_tier("standard"));
        assert!(agy.supports_tier("premium"));
        assert!(!agy.is_tier_restricted());
        assert_eq!(agy.effective_supported_tiers(), vec!["fast", "standard", "premium"]);

        let grok = &cfg.peers["grok"];
        assert!(grok.supports_tier("fast"));
        assert!(grok.supports_tier("FAST"));
        assert!(!grok.supports_tier("standard"));
        assert!(!grok.supports_tier("premium"));
        assert!(grok.is_tier_restricted());
        assert_eq!(grok.effective_supported_tiers(), vec!["fast"]);

        let bad_toml = r#"
[project]
name = "tier-bad"
master = "grok"

[peers.grok]
cli = "grok"
vendor = "xai"
model = "grok-4.7"
supported_tiers = ["fast", "ultra"]
"#;
        let bad_cfg: Config = toml::from_str(bad_toml).unwrap();
        let err = validate_config(&bad_cfg).unwrap_err().to_string();
        assert!(err.contains("unsupported supported_tiers entry 'ultra'"), "{err}");
    }
}
