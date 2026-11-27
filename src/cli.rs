use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "peerswarm",
    version,
    about = "Multi-vendor AI coordinator swarm toolkit (SQLite mail, PM, merges, resources, tmux, GC)",
    long_about = "PeerSwarm coordinates native first-party AI CLIs (Google Antigravity, Anthropic Claude Code, OpenAI Codex) on a shared Linux host using local SQLite state, fair FIFO resource leases, tmux session control, optional GitHub replication, and disk/worktree hygiene.\n\nRun `peerswarm <command> --help` for details on any command. Pass `--json` for structured machine output."
)]
pub struct Cli {
    /// Repository root containing peerswarm.toml (auto-discovered from CWD or PEERSWARM_ROOT)
    #[arg(long, global = true)]
    pub root: Option<PathBuf>,

    /// Emit machine-readable JSON output
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Initialize peerswarm.state/ directories, SQLite DB, and per-peer git worktrees
    Init {
        /// Skip creating git worktrees (initialize directories & DB only)
        #[arg(long)]
        skip_worktrees: bool,
    },

    /// Activate a coordinator peer: heartbeat, show role, unread mail, active items, merges, resources & peer health
    Activate {
        /// Peer ID (defaults to PEERSWARM_PEER env var)
        #[arg(long)]
        peer: Option<String>,
    },

    /// Unified swarm overview: peer health, active milestone, items, merges, and resource leases
    Status {
        /// Skip live tmux/process probing (read cached DB peer state only)
        #[arg(long)]
        no_probe: bool,
    },

    /// Launch configured coordinator CLIs in tmux (resuming saved sessions unless --fresh)
    Launch {
        /// Launch only a single peer ID
        #[arg(long)]
        peer: Option<String>,
        /// Start fresh sessions instead of resuming saved session IDs
        #[arg(long)]
        fresh: bool,
        /// Print launch commands without creating tmux sessions
        #[arg(long)]
        dry_run: bool,
        /// Attach terminal after launching
        #[arg(long)]
        attach: bool,
        /// Send an automatic "activate peerswarm" prompt after startup commands
        #[arg(long)]
        auto_activate: bool,
        /// Do not auto-start the background collector & read-only LAN dashboard window
        #[arg(long)]
        no_dashboard: bool,
    },

    /// Stop running coordinator tmux window(s) or session(s)
    Stop {
        /// Stop only a single peer ID
        #[arg(long)]
        peer: Option<String>,
        /// Kill the entire tmux session instead of only the peer's window
        #[arg(long)]
        kill_session: bool,
    },

    /// Attach operator terminal to the swarm tmux session (optionally focusing a peer)
    Attach {
        /// Peer window/session to focus
        #[arg(long)]
        peer: Option<String>,
    },

    /// Inspect and control peer coordinators (health spy, tmux capture, guarded nudge, breaker)
    Peer {
        #[command(subcommand)]
        cmd: PeerCmd,
    },

    /// Inter-coordinator agent mail (send, inbox, read, ack, thread, list)
    Mail {
        #[command(subcommand)]
        cmd: MailCmd,
    },

    /// Zero-token blocking waiter that wakes when unread mail (or merge/work events) arrive
    Wait {
        /// Peer ID (defaults to PEERSWARM_PEER)
        #[arg(long)]
        peer: Option<String>,
        /// Timeout in seconds (0 = wait forever; exits 124 on timeout)
        #[arg(long, default_value_t = 300)]
        timeout: u64,
        /// SQLite poll interval in milliseconds
        #[arg(long, default_value_t = 500)]
        poll_ms: u64,
        /// Also wake immediately when pending merges exist (useful for master coordinator)
        #[arg(long)]
        merges: bool,
    },

    /// Manage local milestones
    Milestone {
        #[command(subcommand)]
        cmd: MilestoneCmd,
    },

    /// Manage local PM work items (features, tasks, bugs, perf, duels, research)
    Item {
        #[command(subcommand)]
        cmd: ItemCmd,
    },

    /// Master-coordinated merge queue
    Merge {
        #[command(subcommand)]
        cmd: MergeCmd,
    },

    /// Fair FIFO SQLite resource & lock scheduler (exclusive + counting slots, backfill, preflight, teardown grace)
    Resource {
        #[command(subcommand)]
        cmd: ResourceCmd,
    },

    /// Manage per-peer task git worktrees under peerswarm.state/peers/<peer>/tasks/
    Worktree {
        #[command(subcommand)]
        cmd: WorktreeCmd,
    },

    /// Manage date-partitioned cross-agent artifacts under peerswarm.state/work/data/YYYY/MM/DD/
    Artifact {
        #[command(subcommand)]
        cmd: ArtifactCmd,
    },

    /// Optional GitHub replication (milestones, major features -> issues, merges -> PRs; safe offline)
    Gh {
        #[command(subcommand)]
        cmd: GhCmd,
    },

    /// Disk usage visibility across peerswarm.state/, Rust target dirs, worktrees, and SSH remote hosts
    Disk {
        /// Also probe configured [[remote_hosts]] over passwordless SSH
        #[arg(long)]
        remotes: bool,
    },

    /// Subscription quota budgets, token burn telemetry, GPU utilization, and scheduling advice
    Budget {
        /// Sync token JSONLs, sample local GPUs, and probe idle peers' `/usage` before reporting
        #[arg(long)]
        probe: bool,
        /// Force `/usage` probe even on non-idle panes
        #[arg(long)]
        force_probe: bool,
    },

    /// Manage multi-account pools, bidirectional failover, and manual quota rechecks
    Account {
        #[command(subcommand)]
        cmd: AccountCmd,
    },

    /// Run persistent telemetry collector + animated read-only LAN web dashboard (SSE)
    Serve {
        /// Bind address (defaults to [dashboard].bind, e.g. 0.0.0.0)
        #[arg(long)]
        bind: Option<String>,
        /// HTTP port (defaults to [dashboard].port, e.g. 7788)
        #[arg(long)]
        port: Option<u16>,
        /// Disable periodic idle-gated tmux `/usage` probing
        #[arg(long)]
        no_usage_probe: bool,
        /// Disable automatic multi-account failover
        #[arg(long)]
        no_auto_failover: bool,
    },

    /// Safe garbage collection of Rust target dirs, merged worktrees, and stale builds (dry-run by default)
    Gc {
        /// Actually delete matched items (omit for dry-run preview)
        #[arg(long)]
        apply: bool,
        /// Clean idle Rust target* directories
        #[arg(long)]
        targets: bool,
        /// Remove clean, merged task worktrees
        #[arg(long)]
        merged_worktrees: bool,
        /// Remove stale build dirs under caches/builds older than N days
        #[arg(long)]
        stale_builds_days: Option<u64>,
        /// Also scan/clean configured remote hosts over SSH
        #[arg(long)]
        remotes: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum PeerCmd {
    /// List peers and probe live tmux/process/queue health
    Health {
        /// Probe only a single peer
        #[arg(long)]
        peer: Option<String>,
    },
    /// Record an active heartbeat from a coordinator
    Heartbeat {
        #[arg(long)]
        peer: Option<String>,
        #[arg(long)]
        note: Option<String>,
    },
    /// Capture sanitized recent lines from a peer's tmux pane
    Capture {
        #[arg(long)]
        peer: String,
        #[arg(long, default_value_t = 80)]
        lines: usize,
    },
    /// Send a rate-limited, circuit-breaker-guarded tmux nudge to an idle peer
    Nudge {
        #[arg(long)]
        peer: String,
        #[arg(long)]
        message: Option<String>,
        /// Bypass cooldown, idle check, and circuit breaker
        #[arg(long)]
        force: bool,
    },
    /// Manually close/reset a tripped circuit breaker for a peer
    ResetBreaker {
        #[arg(long)]
        peer: String,
    },
    /// Pin or update a peer's saved CLI session/conversation ID
    SetSession {
        #[arg(long)]
        peer: String,
        #[arg(long)]
        session_id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum MailCmd {
    /// Send a message to another peer, `master`, or `all`
    Send {
        #[arg(long)]
        from: Option<String>,
        /// Recipient peer ID, `master`, or `all`
        #[arg(long)]
        to: String,
        #[arg(long)]
        subject: String,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
        /// request|assign|status|proposal|review|decision|blocker|alert|reply
        #[arg(long, default_value = "request")]
        kind: String,
        /// low|normal|high|urgent
        #[arg(long, default_value = "normal")]
        priority: String,
        /// Related local work item ID
        #[arg(long)]
        item: Option<i64>,
        /// Suggested subagent model tier: fast|standard|premium
        #[arg(long)]
        tier: Option<String>,
        /// Thread ID to continue an existing conversation
        #[arg(long)]
        thread: Option<String>,
        /// Related artifact path under peerswarm.state/work/data/...
        #[arg(long)]
        artifact: Option<String>,
        /// Do not auto-nudge an idle recipient via tmux
        #[arg(long)]
        no_nudge: bool,
    },
    /// Show incoming messages for a peer
    Inbox {
        #[arg(long)]
        peer: Option<String>,
        /// Show only unacknowledged messages
        #[arg(long)]
        unread: bool,
        #[arg(long, default_value_t = 30)]
        limit: i64,
    },
    /// Read a message in full (optionally acknowledging it)
    Read {
        id: i64,
        #[arg(long)]
        ack: bool,
        #[arg(long)]
        peer: Option<String>,
    },
    /// Acknowledge one or more message IDs
    Ack {
        #[arg(required = true)]
        ids: Vec<i64>,
        #[arg(long)]
        peer: Option<String>,
    },
    /// Display all messages in a thread
    Thread {
        thread_id: String,
    },
    /// List recent mail across the swarm
    List {
        #[arg(long)]
        peer: Option<String>,
        #[arg(long)]
        item: Option<i64>,
        #[arg(long, default_value_t = 30)]
        limit: i64,
    },
}

#[derive(Debug, Subcommand)]
pub enum MilestoneCmd {
    Create {
        title: String,
        #[arg(long, default_value = "")]
        description: String,
        #[arg(long)]
        active: bool,
        #[arg(long)]
        due: Option<String>,
    },
    List {
        #[arg(long)]
        all: bool,
    },
    Show {
        milestone: String,
    },
    Activate {
        milestone: String,
    },
    Close {
        milestone: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ItemCmd {
    /// Create a local work item
    Create {
        #[arg(long)]
        title: String,
        /// feature|task|bug|perf|infra|duel|research
        #[arg(long, default_value = "task")]
        kind: String,
        /// p0|p1|p2|p3
        #[arg(long, default_value = "p2")]
        priority: String,
        /// Suggested model tier: fast|standard|premium
        #[arg(long, default_value = "standard")]
        tier: String,
        #[arg(long)]
        milestone: Option<String>,
        #[arg(long)]
        parent: Option<i64>,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        created_by: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, default_value = "")]
        labels: String,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
        #[arg(long)]
        gh_issue: Option<i64>,
    },
    /// List work items (defaults to open/active items)
    List {
        #[arg(long)]
        milestone: Option<String>,
        #[arg(long)]
        owner: Option<String>,
        /// open|in_progress|review|blocked|done|cancelled|all
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        tier: Option<String>,
        #[arg(long)]
        all: bool,
    },
    /// Show item details, dependencies, and comments
    Show {
        id: i64,
    },
    /// Update fields on a work item
    Update {
        id: i64,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        priority: Option<String>,
        #[arg(long)]
        tier: Option<String>,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        milestone: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        worktree: Option<String>,
        #[arg(long)]
        labels: Option<String>,
        #[arg(long)]
        gh_issue: Option<i64>,
        #[arg(long)]
        gh_pr: Option<i64>,
        #[arg(long)]
        actor: Option<String>,
    },
    /// Claim an item for a peer (sets owner & status=in_progress)
    Claim {
        id: i64,
        #[arg(long)]
        peer: Option<String>,
    },
    /// Append a progress comment to an item
    Comment {
        id: i64,
        #[arg(long)]
        author: Option<String>,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
    },
    /// Add or remove a blocking dependency between two items
    Dep {
        #[command(subcommand)]
        cmd: DepCmd,
    },
}

#[derive(Debug, Subcommand)]
pub enum DepCmd {
    Add {
        blocker_id: i64,
        #[arg(long)]
        blocks: i64,
    },
    Rm {
        blocker_id: i64,
        #[arg(long)]
        blocks: i64,
    },
}

#[derive(Debug, Subcommand)]
pub enum MergeCmd {
    /// Submit a verified branch to the merge queue
    Enqueue {
        #[arg(long)]
        item: Option<i64>,
        #[arg(long)]
        branch: String,
        #[arg(long)]
        base: Option<String>,
        #[arg(long)]
        sha: Option<String>,
        #[arg(long)]
        peer: Option<String>,
        #[arg(long, default_value = "")]
        summary: String,
        #[arg(long)]
        pr: Option<i64>,
    },
    /// List merge queue entries (defaults to pending/testing/approved)
    List {
        /// pending|testing|approved|merged|rejected|all
        #[arg(long)]
        status: Option<String>,
    },
    /// Claim a merge entry for integration verification
    Claim {
        id: i64,
        #[arg(long)]
        peer: Option<String>,
    },
    /// Update merge entry status (testing|approved|merged|rejected)
    SetStatus {
        id: i64,
        #[arg(long)]
        status: String,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        sha: Option<String>,
        #[arg(long)]
        pr: Option<i64>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ResourceCmd {
    /// Show all configured resources, active lease holders, and queued FIFO tickets
    Status,
    /// Acquire resource lock(s) fairly via SQLite FIFO queue (with optional backfill) and run CMD
    Exec(ResourceExecArgs),
    /// Hold resource lease(s) until signaled or parent exits (writes grant JSON to --ready-file)
    Hold(ResourceHoldArgs),
    /// Pick the least-loaded reachable resource in a configured pool (prints name without locking)
    Pick {
        #[arg(long)]
        pool: String,
        #[arg(long)]
        prefer: Option<String>,
        /// Comma-separated fallback resources if pool is full
        #[arg(long, value_delimiter = ',')]
        fallback: Vec<String>,
        /// Probe candidate hosts via passwordless SSH
        #[arg(long)]
        probe_ssh: bool,
    },
    /// Reap leases/tickets belonging to dead processes
    Reap,
    /// Print resource names validated and sorted in canonical lock order
    Canonical {
        #[arg(long, value_delimiter = ',', required = true)]
        locks: Vec<String>,
    },
    /// Release a specific ticket/lease by sequence number
    Release {
        seq: i64,
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Args)]
pub struct ResourceExecArgs {
    /// Comma-separated resource names (canonicalized automatically per peerswarm.toml)
    #[arg(long, value_delimiter = ',', required = true)]
    pub locks: Vec<String>,
    /// Acquire ALL slots of any counting resource exclusively (umbrella lock)
    #[arg(long)]
    pub exclusive: bool,
    /// Maximum seconds to wait in queue (exit 75 on timeout)
    #[arg(long, default_value_t = 7200)]
    pub wait: u64,
    /// Enforce hard wall-time bound in seconds (enables bounded backfill; exit 124 on overrun)
    #[arg(long)]
    pub max_run: Option<u64>,
    /// Seconds to wait after forwarding SIGTERM before SIGKILL (default 80s for systemd 90s)
    #[arg(long, default_value_t = 80)]
    pub stop_grace: u64,
    /// Gate mode: children may take sub-locks declared by this outer hold without nesting refusal
    #[arg(long)]
    pub gate: bool,
    /// Shell command run before enqueue and at grant while locks are held (exit 78 on failure)
    #[arg(long)]
    pub preflight: Option<String>,
    /// Run --preflight only at grant, not before enqueue
    #[arg(long)]
    pub preflight_at_grant: bool,
    /// Timeout in seconds for each preflight execution
    #[arg(long, default_value_t = 300)]
    pub preflight_timeout: u64,
    /// Human-readable owner label (defaults to PEERSWARM_PEER or USER)
    #[arg(long)]
    pub owner: Option<String>,
    /// Optional nice increment applied to child process (e.g. 19 for CPU builds)
    #[arg(long)]
    pub nice: Option<i32>,
    /// Command and arguments to execute while holding the resource(s)
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ResourceHoldArgs {
    /// Comma-separated resource names (omit if using --pool)
    #[arg(long, value_delimiter = ',')]
    pub locks: Vec<String>,
    /// Auto-pick a resource from a configured pool instead of naming --locks
    #[arg(long)]
    pub pool: Option<String>,
    #[arg(long)]
    pub prefer: Option<String>,
    #[arg(long, value_delimiter = ',')]
    pub fallback: Vec<String>,
    #[arg(long)]
    pub probe_ssh: bool,
    #[arg(long)]
    pub exclusive: bool,
    #[arg(long, default_value_t = 7200)]
    pub wait: u64,
    #[arg(long)]
    pub max_run: Option<u64>,
    #[arg(long, default_value_t = 80)]
    pub stop_grace: u64,
    #[arg(long)]
    pub gate: bool,
    /// Write atomic grant JSON to this path once the lease is granted
    #[arg(long)]
    pub ready_file: Option<PathBuf>,
    /// Stop/remove this Docker container before releasing the lease on teardown
    #[arg(long)]
    pub container: Option<String>,
    #[arg(long)]
    pub owner: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum WorktreeCmd {
    /// Create a task worktree under peerswarm.state/peers/<peer>/tasks/<task>
    Create {
        #[arg(long)]
        peer: Option<String>,
        #[arg(long)]
        task: String,
        #[arg(long)]
        base: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        item: Option<i64>,
        /// Skip configured post_create_hook (e.g. submodule init)
        #[arg(long)]
        no_hook: bool,
    },
    /// List repository git worktrees with peer ownership, dirty/merged status, and active PIDs
    List {
        #[arg(long)]
        peer: Option<String>,
    },
    /// Safely remove a task worktree by slug or path (checks active PIDs and dirty state)
    Remove {
        target: String,
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ArtifactCmd {
    /// Store content under peerswarm.state/work/data/YYYY/MM/DD/<name> and index in SQLite
    Put {
        #[arg(long)]
        name: String,
        #[arg(long)]
        from_file: Option<PathBuf>,
        #[arg(long)]
        content: Option<String>,
        /// brief|report|review|log|patch|note
        #[arg(long, default_value = "note")]
        kind: String,
        #[arg(long)]
        item: Option<i64>,
        #[arg(long)]
        peer: Option<String>,
        #[arg(long, default_value = "")]
        description: String,
    },
    /// Allocate and print a dated artifact path under peerswarm.state/work/data/YYYY/MM/DD/
    Path {
        #[arg(long)]
        name: String,
    },
    /// List recorded artifacts
    List {
        #[arg(long)]
        item: Option<i64>,
        #[arg(long, default_value_t = 30)]
        limit: i64,
    },
}

#[derive(Debug, Subcommand)]
pub enum GhCmd {
    /// Check GitHub CLI auth & connectivity (non-blocking)
    Status,
    /// Replicate configured local milestones & feature items to GitHub
    Sync {
        #[arg(long)]
        milestone: Option<String>,
        #[arg(long)]
        dry_run: bool,
        /// Warn instead of failing if GitHub is offline
        #[arg(long)]
        best_effort: bool,
    },
    /// Import open GitHub milestones, issues, and optionally PRs into local SQLite
    Import {
        #[arg(long)]
        milestone: Option<String>,
        #[arg(long)]
        prs: bool,
    },
    /// Create a GitHub PR mapped to a local work item
    PrCreate {
        #[arg(long)]
        item: i64,
        #[arg(long)]
        branch: String,
        #[arg(long)]
        base: Option<String>,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
        #[arg(long)]
        draft: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum AccountCmd {
    /// List configured accounts across peers with active status, 5h/7d %, and reset times
    List {
        #[arg(long)]
        peer: Option<String>,
    },
    /// Switch a peer's active account (relaunches tmux pane with `--resume` to preserve session)
    Switch {
        peer: String,
        /// Target account ID (omit to automatically pick the best standby account)
        account: Option<String>,
        /// Skip probing `/usage` after switching
        #[arg(long)]
        no_probe: bool,
        /// Optional reason recorded in the event log & master alert
        #[arg(long)]
        reason: Option<String>,
    },
    /// Clear exhaustion/cooldown flags, immediately re-probe `/usage`, and optionally failover
    Recheck {
        #[arg(long)]
        peer: Option<String>,
        /// Automatically switch to a standby account if the active account is still depleted
        #[arg(long)]
        auto_switch: bool,
    },
    /// Manually record an account's remaining quota % (operator override / calibration)
    SetQuota {
        peer: String,
        account: String,
        #[arg(long)]
        weekly: Option<f64>,
        #[arg(long)]
        five_hour: Option<f64>,
        #[arg(long)]
        weekly_resets: Option<String>,
    },
}
