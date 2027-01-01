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
        /// Attach terminal after launching (not recommended for logging console; see `--follow`)
        #[arg(long)]
        attach: bool,
        /// Stay attached in foreground as a dedicated swarm logging console (tails peerswarm.state/work/swarm.log without taking over any vendor UI)
        #[arg(long)]
        follow: bool,
        /// Send an automatic "activate peerswarm" kickoff prompt after startup (default: true; kept for compatibility)
        #[arg(long)]
        auto_activate: bool,
        /// Skip sending the automatic "activate peerswarm" kickoff prompt after startup
        #[arg(long)]
        no_activate: bool,
        /// Do not auto-start the background collector & read-only LAN dashboard window
        #[arg(long)]
        no_dashboard: bool,
    },

    /// Cleanly restart one peer or the entire swarm (e.g. after CLI upgrade), resuming sessions & prompting recovery
    Restart {
        /// Restart only a single peer ID (omit to restart all configured peers)
        #[arg(long)]
        peer: Option<String>,
        /// Use SIGKILL before respawning (avoids graceful-exit subagent cancellation)
        #[arg(long)]
        kill: bool,
        /// Rotate to fresh dated session(s) with a redacted handoff snapshot instead of resuming saved session IDs
        #[arg(long)]
        fresh: bool,
        /// Do not send the recovery kickoff prompt after restart
        #[arg(long)]
        no_recover_prompt: bool,
        /// Reason recorded in the event log & recovery prompt
        #[arg(long, default_value = "managed restart / CLI update")]
        reason: String,
    },

    /// Stop running coordinator tmux window(s) or session(s) (marks desired_state=stopped so watchdog won't auto-restart)
    Stop {
        /// Stop only a single peer ID
        #[arg(long)]
        peer: Option<String>,
        /// Kill the entire tmux session instead of only the peer's window
        #[arg(long)]
        kill_session: bool,
        /// Send SIGKILL instead of SIGTERM before stopping
        #[arg(long)]
        kill: bool,
    },

    /// Attach operator terminal to the swarm tmux session (optionally focusing a peer)
    Attach {
        /// Peer window/session to focus
        #[arg(long)]
        peer: Option<String>,
    },

    /// View or follow the unified swarm console log (peerswarm.state/work/swarm.log)
    Logs {
        /// Follow new log lines continuously (Ctrl-C to exit)
        #[arg(long, short = 'f')]
        follow: bool,
        /// Number of recent lines to display initially
        #[arg(long, short = 'n', default_value_t = 120)]
        lines: usize,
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

    /// Cross-vendor code review & proactive pre-code design RFC workflow (request, claim, submit, waive, reroute, list)
    Review {
        #[command(subcommand)]
        cmd: ReviewCmd,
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
        /// Size PeerSwarm's folders on this host and write the result to this JSON file (the dashboard's Host Detail job)
        #[arg(long, conflicts_with = "remotes")]
        scan_out: Option<PathBuf>,
        /// With --scan-out: measure this configured remote host over one SSH call instead (skipped, with the cached numbers kept, while it is in use)
        #[arg(long, requires = "scan_out")]
        host: Option<String>,
        /// With --host: measure it even while it is in use, with no host reservation (#18543)
        #[arg(long, requires = "host")]
        allow_busy: bool,
    },

    /// Host health probe (#677): show each probed host's state, or probe one now (`--probe`; changes no state and
    /// sends nothing). Hosts are `[[remote_hosts]]` with `health_probe = true`.
    HostHealth {
        /// Probe this host now and print what it found
        #[arg(long)]
        probe: Option<String>,
        /// With --probe: also run the GPU benchmark, only if the host's GPU lock is free right now
        #[arg(long, requires = "probe")]
        bench: bool,
    },

    /// Subscription quota budgets, token burn telemetry, GPU utilization, and scheduling advice
    Budget {
        /// Sync token JSONLs, sample local GPUs, and probe idle peers' `/usage` before reporting
        #[arg(long)]
        probe: bool,
        /// Force `/usage` probe even on non-idle panes
        #[arg(long)]
        force_probe: bool,
        /// Enable throttle override (ignore MODERATE/CONSERVE/hard-floor) for a peer
        #[arg(long)]
        ignore_throttle: Option<String>,
        /// Disable throttle override (restore automatic pacing) for a peer
        #[arg(long)]
        restore_throttle: Option<String>,
    },

    /// Manage multi-account pools, bidirectional failover, and manual quota rechecks
    Account {
        #[command(subcommand)]
        cmd: AccountCmd,
    },

    /// Auto-scheduling advisor: ranks eligible vendors for a new task (respects drain/pause, budgets, WIP & affinity)
    Schedule {
        /// Work kind: feature|bug|perf|duel|task|infra|research|review|design
        #[arg(long, default_value = "task")]
        kind: String,
        /// Suggested model tier: fast|standard|premium
        #[arg(long, default_value = "standard")]
        tier: String,
        /// Optional task title (logged/echoed for context)
        #[arg(long)]
        title: Option<String>,
        /// Comma-separated peer IDs to exclude (e.g. author peer when picking a cross-vendor reviewer)
        #[arg(long, value_delimiter = ',')]
        exclude: Vec<String>,
        /// Use cached DB peer state without live tmux probing
        #[arg(long)]
        no_probe: bool,
        /// Preview the pacing-surplus / GPU scheduling poke digest without sending mail
        #[arg(long)]
        poke_preview: bool,
        /// Dispatch one scheduling poke immediately to the highest-surplus selector peer
        #[arg(long)]
        poke: bool,
        /// Use GPU-idle priority ordering when running `--poke-preview` or `--poke`
        #[arg(long)]
        gpu_priority: bool,
        /// Send a high-concurrency Burst Mode directive directly to this peer (combine with --poke-preview to dry-run)
        #[arg(long)]
        burst: Option<String>,
        /// Optional free-text goal to include in a `--burst <peer>` directive
        #[arg(long)]
        goal: Option<String>,
        /// Also enable ignore-throttle override on the `--burst <peer>` target
        #[arg(long)]
        ignore_throttle: bool,
        /// Show the pacing-selected duty steward for ordinary operational follow-ups & merge landings
        #[arg(long)]
        steward: bool,
    },

    /// Zero-token board hygiene & PM drift audit (bottlenecks, parked WIP, phase/dep mismatches, handoffs)
    Audit {
        /// Override inactivity hours before an `in_progress` item or bottleneck is flagged as stalled
        #[arg(long)]
        stale_hours: Option<u64>,
        /// Evaluate hybrid drift/periodic triggers and dispatch an audit poke if due
        #[arg(long)]
        poke: bool,
    },

    /// Register, inspect, or clear reactive wake triggers when deferring work behind a blocker
    Watch {
        #[command(subcommand)]
        cmd: WatchCmd,
    },

    /// Restart-proof durable detached background jobs (systemd-run --user locally or over SSH)
    Job {
        #[command(subcommand)]
        cmd: JobCmd,
    },

    /// Google Colab overflow compute lane telemetry, status, and orphan session reaper
    Colab {
        #[command(subcommand)]
        cmd: ColabCmd,
    },

    /// Manage operator dashboard sessions, passkeys, and token rotation
    Auth {
        #[command(subcommand)]
        cmd: AuthCmd,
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
        /// Disable watchdog auto-restart of unexpectedly exited peers
        #[arg(long)]
        no_watchdog: bool,
        /// Disable periodic zero-LLM external GitHub repo watching (`[github].watch_repos`)
        #[arg(long)]
        no_gh_watch: bool,
        /// Don't start this server's own background model work: summaries, screen checks and the code review worker.
        /// Quick questions still work. For scratch servers only: live reviews need that worker
        #[arg(long)]
        no_summarizer: bool,
    },

    /// Watch `peerswarm serve` and send an alert if its collector stops. Never restarts, stops or types into anything
    ServerWatch {
        /// Run just before a planned restart: no alert for up to 5 minutes, until the new server is healthy. Once per
        /// server process
        #[arg(long)]
        planned_restart: bool,
    },

    /// Unified Operator Inbox: file human decisions (mirrors to ticket/GitHub + iOS Web Push) or reply
    Ask {
        #[command(subcommand)]
        cmd: AskCmd,
    },

    /// Read-only protocol & feature compatibility report for coordinator-to-worker dispatch (never touches peerswarm.db)
    WorkerCompat {
        /// Optional expected remote protocol version to verify locally (exits 78 on mismatch)
        #[arg(long)]
        verify_protocol: Option<u32>,
        /// Optional required feature string(s) to verify locally (repeatable; exits 78 if missing)
        #[arg(long = "require-feature")]
        require_features: Vec<String>,
        /// Emit ONLY the exact single-line positive verification token on stdout on pass (exits 78 with empty stdout on mismatch)
        #[arg(long)]
        verify_line: bool,
    },

    /// Working-set GC (#73): `--plan` lists candidates with liveness reasons; `--apply` removes only non-live ones, writing an audit row for each
    #[command(args_conflicts_with_subcommands = true)]
    Gc {
        #[command(subcommand)]
        cmd: Option<GcCmd>,
        /// Read-only candidate list per kind (the default without --apply)
        #[arg(long, conflicts_with = "apply")]
        plan: bool,
        /// Remove non-live candidates of --kinds (needs --actor); unpushed worktree work is archived first
        #[arg(long)]
        apply: bool,
        /// Comma-separated kinds: worktrees, task-caches, builds, tmp, kache (plan default: all)
        #[arg(long, value_delimiter = ',')]
        kinds: Vec<String>,
        /// Only paths untouched for at least N days (default 1 = 24 h)
        #[arg(long, conflicts_with = "older_than_hours")]
        older_than_days: Option<u64>,
        /// Only paths untouched for at least N hours (minimum 3); a path changed within that time (at most 24 h) is in use
        #[arg(long)]
        older_than_hours: Option<u64>,
        /// Who is removing: a configured peer, operator, or operator-ui
        #[arg(long)]
        actor: Option<String>,
        /// Opaque session/device id (a hash, never a token) recorded with --actor
        #[arg(long)]
        session: Option<String>,
        /// Host to act on: this host, or with --request (or the scraps/build_caches kinds) any configured host, comma-separated for a group run in order
        #[arg(long)]
        host: Option<String>,
        /// Also write the JSON result to this file (atomically), e.g. work/data/host-gc/<host>-plan.json
        #[arg(long)]
        out: Option<PathBuf>,
        /// With --apply: remove only what this saved `gc --plan --out` file listed as removable (same host, kinds and age)
        #[arg(long, requires = "apply")]
        from_plan: Option<PathBuf>,
        /// With --apply: first make a preview for these choices and save it to this file, then remove only what it listed as removable (as --from-plan does)
        #[arg(long, requires = "apply", conflicts_with = "from_plan")]
        plan_out: Option<PathBuf>,
        /// With --apply: the dashboard cleanup this run is (#585): per-host steps, summaries under work/data/host-gc, kinds also scraps and build_caches
        #[arg(long, requires = "apply", conflicts_with_all = ["from_plan", "plan_out"])]
        request: Option<String>,
        /// The dashboard cleanup or preview (#585) runs while its host is in use, with no host
        /// reservation: the engine's per-entry guards (live processes, mounts, jobs, units, open PRs,
        /// age) decide what is removed (#18543)
        #[arg(long)]
        allow_busy: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum GcCmd {
    /// Removal audit rows (newest first)
    Audit {
        #[arg(long)]
        host: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
}

#[derive(Debug, Subcommand)]
pub enum AskCmd {
    /// File an operator decision request (surfaces in Dashboard Inbox, mirrors to ticket/GH, sends Web Push)
    Create {
        /// Requesting peer ID (defaults to $PEERSWARM_PEER)
        #[arg(long)]
        from: Option<String>,
        /// Short decision title
        #[arg(long)]
        subject: String,
        /// Full context, evidence, and trade-offs
        #[arg(long)]
        body: Option<String>,
        /// Read body from file
        #[arg(long)]
        body_file: Option<PathBuf>,
        /// Your concise recommended choice
        #[arg(long)]
        recommendation: Option<String>,
        /// Pipe-separated quick-reply choices for mobile buttons (e.g. "Close #2941 (Recommended)|Keep open")
        #[arg(long, value_delimiter = '|')]
        options: Vec<String>,
        /// Linked local PM item ID (mirrors the ask & answer onto the ticket and its GH issue)
        #[arg(long)]
        item: Option<i64>,
        /// Explicit GitHub issue number to comment on (auto-derived from --item when linked)
        #[arg(long)]
        gh_issue: Option<i64>,
        /// Priority: normal|high|urgent
        #[arg(long, default_value = "high")]
        priority: String,
        /// Optional supporting artifact path
        #[arg(long)]
        artifact: Option<String>,
        /// Skip commenting on GitHub issue
        #[arg(long)]
        no_gh: bool,
        /// Skip firing Web Push notification
        #[arg(long)]
        no_push: bool,
    },
    /// List operator inbox asks
    List {
        /// Filter by status: open|answered|dismissed (default: all, open first)
        #[arg(long)]
        status: Option<String>,
        /// Max rows to show
        #[arg(long, default_value_t = 30)]
        limit: usize,
    },
    /// Show full details of an operator ask
    Show { id: i64 },
    /// Answer an operator ask (notifies requesting peer + master and records decision on ticket)
    Reply {
        id: i64,
        /// Decision / answer text
        #[arg(long)]
        answer: String,
        /// Actor name (defaults to 'operator')
        #[arg(long, default_value = "operator")]
        by: String,
    },
    /// Dismiss an operator ask without taking action
    Dismiss {
        id: i64,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Print (or rotate) the Operator Inbox auth token & VAPID public key (for unlocking mobile PWA replies/push)
    Token {
        /// Generate a fresh operator token and lock: sign out every device and turn off all phone alerts (passkeys stay)
        #[arg(long)]
        rotate: bool,
    },
    /// Send a test Web Push notification to all subscribed devices
    TestPush {
        #[arg(long, default_value = "PeerSwarm test notification from raptor!")]
        message: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum AuthCmd {
    /// List active operator dashboard sessions, or lock: sign out every device and turn off all phone alerts
    Sessions {
        /// List active operator sessions (the default)
        #[arg(long)]
        list: bool,
        /// Lock: sign out every device, turn off phone alerts on all of them, and refuse sign-ins already under way
        #[arg(long)]
        revoke_all: bool,
    },
    /// List or remove registered operator WebAuthn passkeys
    Passkeys {
        #[command(subcommand)]
        cmd: PasskeyCmd,
    },
    /// Rotate the operator token and lock: sign out every device and turn off all phone alerts (passkeys stay).
    /// If you edit the key file by hand instead, phone alerts stay on until you run `auth sessions --revoke-all`
    RotateToken,
}

#[derive(Debug, Subcommand)]
pub enum PasskeyCmd {
    /// List registered operator passkeys
    List,
    /// Remove a passkey by ID (e.g. pk_3f9a12c0) and revoke all sessions it created
    Remove { id: String },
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
    /// Stop scheduling new tasks to a peer while letting it finish existing work
    Drain {
        peer: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Mark a peer out-of-service for scheduling
    Pause {
        peer: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Resume scheduling new tasks to a drained or paused peer
    Resume {
        peer: String,
    },
    /// List active & recent subagents tracked from CLI session logs (with lifetimes and token burn)
    Subagents {
        #[arg(long)]
        peer: Option<String>,
        #[arg(long, default_value_t = 30)]
        limit: i64,
    },
}

#[derive(Debug, Subcommand)]
pub enum MailCmd {
    /// Send a message to another peer, `master`, `steward`, `operator`, or `all`
    Send {
        #[arg(long)]
        from: Option<String>,
        /// Recipient peer ID, `master`, `steward` (pacing-selected duty steward), `operator` (`--kind chat` only; decisions go through `ask create`), or `all`. `system` (automated alerts) takes no replies
        #[arg(long)]
        to: String,
        #[arg(long)]
        subject: String,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
        /// request|assign|status|proposal|review|decision|blocker|alert|reply|chat (peer `status` is quiet unless --priority high|urgent)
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
        /// Reply to an existing message ID (explicitly attaches its context_refs and defaults thread/item)
        #[arg(long)]
        reply_to: Option<i64>,
        /// Attach explicit entity context ref in `<kind>:<id>` form (repeatable, max 4)
        #[arg(long = "context")]
        context: Vec<String>,
        /// Do not auto-nudge an idle recipient via tmux
        #[arg(long)]
        no_nudge: bool,
        /// Explicitly allow sending non-reply mail to a draining or paused peer (for urgent, time-limited wind-down/handoff coordination)
        #[arg(long)]
        allow_draining: bool,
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
        /// Override draining/paused or unsupported-tier assignment guard on `--owner`
        #[arg(long)]
        force: bool,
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
        /// Show all unblocked open + idle unstarted in_progress items safely claimable by `--peer` (or `$PEERSWARM_PEER`), including cross-claimable items
        #[arg(long)]
        claimable: bool,
        /// Peer ID for `--claimable` filtering (defaults to `$PEERSWARM_PEER`)
        #[arg(long)]
        peer: Option<String>,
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
        /// Override draining/paused or unsupported-tier assignment guard when changing `--owner`
        #[arg(long)]
        force: bool,
    },
    /// Claim an item for a peer (sets owner & status=in_progress; guards live other-peer work unless --force)
    Claim {
        id: i64,
        #[arg(long)]
        peer: Option<String>,
        /// Override live-work, worktree, pin, or grace-window cross-claim guard (use only after coordinating)
        #[arg(long)]
        force: bool,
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
    /// Submit a verified branch to the merge queue (Tier 0 `--review-tier fast` or Tier 1 `--review-tier standard --reviewer auto`)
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
        /// Review tier: fast (Tier 0 small/low-risk self-review) or standard (Tier 1 cross-vendor review)
        #[arg(long, default_value = "standard")]
        review_tier: String,
        /// Optionally request a cross-vendor code review immediately: peer ID or "auto"
        #[arg(long)]
        reviewer: Option<String>,
        /// Suggested model tier for the review subagent when --reviewer is set: fast|standard|premium
        #[arg(long, default_value = "standard")]
        reviewer_tier: String,
        /// Optional report/brief artifact path attached to the review request
        #[arg(long)]
        artifact: Option<String>,
        /// Deprecated (ignored for peer-assigned reviews; reviewers are always notified)
        #[arg(long, hide = true)]
        no_mail: bool,
        /// Mark the linked --item as done when this merge lands (default: false; leave item open for partial/multi-PR work)
        #[arg(long)]
        closes_item: bool,
        #[arg(long, default_value = "")]
        summary: String,
        #[arg(long)]
        pr: Option<i64>,
    },
    /// Show details of a single merge queue entry
    Show {
        id: i64,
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
        /// Record file that land-pr wrote when it created the PR (with --status merged, --sha and
        /// --pr). A missing or invalid file only prints a warning. Put this option last.
        #[arg(long, value_name = "FILE", num_args = 0..=1, default_missing_value = "")]
        landing_record: Vec<std::ffi::OsString>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ReviewCmd {
    /// Request a cross-vendor code review (`--kind code`) or proactive 1-page design RFC critique (`--kind design`)
    Request {
        /// Review kind: code (Tier 1 diff audit) or design (Tier 2 pre-code RFC)
        #[arg(long, default_value = "code")]
        kind: String,
        /// Author peer ID (defaults to PEERSWARM_PEER)
        #[arg(long)]
        from: Option<String>,
        /// Reviewer peer ID, "auto" (pick best cross-vendor peer), or "all" (for --kind design RFCs)
        #[arg(long, default_value = "auto")]
        to: String,
        /// Suggested subagent tier (reviewer coordinator has discretion): fast|standard|premium
        #[arg(long, default_value = "standard")]
        tier: String,
        /// Linked merge queue entry ID (auto-inherits branch/sha/item and syncs approval)
        #[arg(long)]
        merge: Option<i64>,
        /// Linked local work item ID
        #[arg(long)]
        item: Option<i64>,
        /// Branch being reviewed (inferred from --merge when linked)
        #[arg(long)]
        branch: Option<String>,
        /// Commit SHA being reviewed (inferred from --merge when linked)
        #[arg(long)]
        sha: Option<String>,
        /// Exact ancestor commit SHA (standalone code review; requires full --sha)
        #[arg(long)]
        base: Option<String>,
        /// Related RFC brief or report artifact path under peerswarm.state/work/data/...
        #[arg(long)]
        artifact: Option<String>,
        /// Short review context/scope summary
        #[arg(long, default_value = "")]
        summary: String,
        /// Review engine: auto (prefer OpenCodeReview when enabled, fallback to peer), ocr (force OCR), or peer (normal coordinator review)
        #[arg(long, default_value = "auto")]
        engine: String,
        /// Deprecated (ignored for peer-assigned reviews; reviewers are always notified)
        #[arg(long, hide = true)]
        no_mail: bool,
        /// Pick reviewer from cached DB state without live tmux probing
        #[arg(long)]
        no_probe: bool,
    },
    /// Mark a pending review as in_progress (optional ack when launching the review subagent)
    Claim {
        id: i64,
        #[arg(long)]
        peer: Option<String>,
    },
    /// Submit review findings & verdict (`approved`, `changes_requested`, or `commented`)
    Submit {
        id: i64,
        /// Reviewing peer ID (defaults to PEERSWARM_PEER)
        #[arg(long)]
        peer: Option<String>,
        /// Verdict: approved|changes_requested|commented (aliases: approve, request_changes, comment)
        #[arg(long)]
        verdict: String,
        /// Actual subagent tier the reviewer coordinator chose: fast|standard|premium
        #[arg(long)]
        actual_tier: Option<String>,
        /// Count of [BLOCKER] findings (must be 0 to approve)
        #[arg(long, default_value_t = 0)]
        blockers: i64,
        /// Count of [IMPORTANT] findings
        #[arg(long, default_value_t = 0)]
        important: i64,
        /// Count of [NIT] findings (informational; never blocks)
        #[arg(long, default_value_t = 0)]
        nits: i64,
        /// Concise review summary / key findings
        #[arg(long, default_value = "")]
        summary: String,
        /// Optional detailed review report artifact path
        #[arg(long)]
        report: Option<String>,
        /// Do not send automatic author/master notification mail
        #[arg(long)]
        no_mail: bool,
    },
    /// Master/operator waiver to override unresolved [IMPORTANT] findings (recorded in audit log)
    Waive {
        id: i64,
        /// Acting peer (must be master or "operator"; defaults to PEERSWARM_PEER)
        #[arg(long)]
        by: Option<String>,
        /// Concise rationale for overriding or waiving the review findings
        #[arg(long)]
        reason: String,
        /// Third vendor peer that broke a tie (required if master is waiving findings on its own code, unless --operator-note)
        #[arg(long)]
        tiebreak_by: Option<String>,
        /// Explicitly flag this override in a high-priority note to the operator
        #[arg(long)]
        operator_note: bool,
        /// Explicitly permit waiving a review that still has [BLOCKER] findings
        #[arg(long)]
        allow_blocker_waive: bool,
        /// Suppress waiver notification mail
        #[arg(long)]
        no_mail: bool,
    },
    /// Reroute a stalled/pending review to another healthy cross-vendor peer
    Reroute {
        id: i64,
        /// Target reviewer peer ID or "auto" (excludes both author and current reviewer)
        #[arg(long, default_value = "auto")]
        to: String,
        /// Actor initiating the reroute (defaults to PEERSWARM_PEER)
        #[arg(long)]
        actor: Option<String>,
        /// Reason for rerouting (e.g. "reviewer quota exhausted")
        #[arg(long)]
        reason: Option<String>,
        /// Use cached DB state without live tmux probing
        #[arg(long)]
        no_probe: bool,
    },
    /// Cancel an obsolete review request
    Cancel {
        id: i64,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Show detailed status of a single review
    Show {
        id: i64,
    },
    /// List reviews (defaults to open/pending/in_progress/changes_requested)
    List {
        #[arg(long)]
        reviewer: Option<String>,
        #[arg(long)]
        author: Option<String>,
        /// code|design
        #[arg(long)]
        kind: Option<String>,
        /// pending|in_progress|approved|changes_requested|commented|waived|cancelled|all
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        merge: Option<i64>,
        #[arg(long)]
        item: Option<i64>,
        #[arg(long)]
        all: bool,
        #[arg(long, default_value_t = 40)]
        limit: i64,
    },
    /// Manage Alibaba OpenCodeReview (`ocr`) integration (status, runtime on/off toggle, manual run, vendor cooldowns)
    Ocr {
        #[command(subcommand)]
        cmd: OcrCmd,
    },
}

#[derive(Debug, Subcommand)]
pub enum OcrCmd {
    /// Show OpenCodeReview status, binary/API key readiness, worker health, and per-vendor cooldowns
    Status,
    /// Enable preferential OpenCodeReview for `--kind code` reviews at runtime
    On,
    /// Disable OpenCodeReview at runtime (drains queued OCR reviews to normal peer-agent mail)
    Off,
    /// Toggle OCR credit-fallback model chain (e.g. DeepSeek V4 Pro) when a vendor is out of credits
    Fallback {
        /// "on" or "off"
        state: String,
    },
    /// Execute OpenCodeReview synchronously on a specific review ID
    Run {
        id: i64,
    },
    /// Clear active API/billing cooldown(s) so vendor(s) retry OpenCodeReview immediately
    ClearCooldown {
        /// Optional vendor name (e.g. google, anthropic, openai); omit to clear all vendors
        #[arg(long)]
        vendor: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ResourceCmd {
    /// Show all configured resources, active lease holders, and queued FIFO tickets
    Status,
    /// Show which hosts are in use (exclusive tickets, capacity-1 serving locks, unmapped exclusive tickets)
    ExclusiveHosts {
        /// Leave out this ticket seq (repeatable), e.g. the caller's own lease
        #[arg(long = "ignore-ticket", value_delimiter = ',')]
        ignore_ticket: Vec<i64>,
        /// Leave out tickets of this durable job id (repeatable)
        #[arg(long = "ignore-job", value_delimiter = ',')]
        ignore_job: Vec<i64>,
    },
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
    /// Atomically drop a subset of locks from a held ticket while keeping at least one lock held
    Drop {
        /// Sequence number of the held resource ticket
        seq: i64,
        /// Comma-separated concrete lock names to release
        #[arg(long, value_delimiter = ',', required = true)]
        locks: Vec<String>,
        /// Path to the ready-file written by `peerswarm resource hold --ready-file` matching <seq>
        #[arg(long)]
        ready_file: Option<PathBuf>,
        /// Stop and verify absence of this Docker container on the dropped host(s) before freeing
        #[arg(long)]
        container: Option<String>,
        /// Explicit cooperative revocation: waive missing-evidence refusal when dropping locks
        /// without positive scoped teardown evidence (requires holder PID, ancestor PID, or
        /// matching --ready-file; incompatible with --container; concrete probes still run)
        #[arg(long)]
        surrender: bool,
        /// Force operator recovery (bypass holder/descendant/ready-file auth or stale dead-caller reservation)
        #[arg(long)]
        force: bool,
    },
    /// Atomically enable or disable unified count-based resource pool mode (`schema_meta['pools_active']`)
    PoolMode {
        #[command(subcommand)]
        cmd: PoolModeCmd,
    },
    /// Mark any resource (pool member or standalone host like `maxq`) as draining/drained
    Drain {
        resource: String,
        #[arg(long)]
        reason: String,
        /// Actor label (defaults to PEERSWARM_PEER or USER)
        #[arg(long)]
        by: Option<String>,
    },
    /// Clear drain state on a resource and re-enable new grants immediately
    Undrain {
        resource: String,
        /// Actor label (defaults to PEERSWARM_PEER or USER)
        #[arg(long)]
        by: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum PoolModeCmd {
    /// Atomically flip `pools_active` to `'1'` (or refresh pool metadata when already active), verifying 0 conflicting legacy sparks / pre-v30 / pool-member queued tickets and applying optional `--drain <res>:<reason>` entries in one transaction
    Enable {
        /// Initial drain spec(s) in `<resource>:<reason>` format (repeatable)
        #[arg(long = "drain")]
        drains: Vec<String>,
        /// Actor label (defaults to PEERSWARM_PEER or USER)
        #[arg(long)]
        by: Option<String>,
    },
    /// Atomically refresh `pools_members_json` and `pools_fail_closed_json` in SQLite after editing pool membership in `peerswarm.toml` (e.g. adding `kakapo`/`cassowary` on RoCE)
    Sync {
        /// Optional drain spec(s) in `<resource>:<reason>` format (repeatable)
        #[arg(long = "drain")]
        drains: Vec<String>,
        /// Actor label (defaults to PEERSWARM_PEER or USER)
        #[arg(long)]
        by: Option<String>,
    },
    /// Atomically flip `pools_active` back to `'0'` (verifying 0 active pool-count / concrete `ostrich..kiwi` tickets and 0 queued pool-member tickets)
    Disable {
        /// Actor label (defaults to PEERSWARM_PEER or USER)
        #[arg(long)]
        by: Option<String>,
    },
}

#[derive(Debug, Args)]
pub struct ResourceExecArgs {
    /// Comma-separated resource names (canonicalized automatically per peerswarm.toml)
    #[arg(long, value_delimiter = ',', required = true)]
    pub locks: Vec<String>,
    /// Comma-separated preferred member names for counted pool grants (tried in listed order)
    #[arg(long)]
    pub prefer: Option<String>,
    /// Restrict a counted pool grant to an explicit member subset: `<pool>=<m1,m2,...>` (repeatable)
    #[arg(long = "pool-allow")]
    pub pool_allow: Vec<String>,
    /// Acquire ALL slots of any counting resource exclusively (umbrella lock)
    #[arg(long)]
    pub exclusive: bool,
    /// Maximum seconds to wait in queue (exit 75 on timeout)
    #[arg(long, default_value_t = 7200)]
    pub wait: u64,
    /// Enforce hard wall-time bound in seconds (enables bounded backfill unless --no-backfill; exit 124 on overrun)
    #[arg(long)]
    pub max_run: Option<u64>,
    /// Disallow bounded backfill and do not advertise a finite release_by_epoch (used for fenced remote leases)
    #[arg(long)]
    pub no_backfill: bool,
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
    /// Optional task/slug label recorded on the lease ticket for Mission Control attribution (§9.4)
    #[arg(long)]
    pub task: Option<String>,
    /// Optional git branch recorded on the lease ticket (§9.4)
    #[arg(long)]
    pub branch: Option<String>,
    /// Optional git SHA recorded on the lease ticket (§9.4)
    #[arg(long)]
    pub sha: Option<String>,
    /// Optional nice increment applied to child process (e.g. 19 for CPU builds)
    #[arg(long)]
    pub nice: Option<i32>,
    /// Allow enqueuing a currently infeasible pool request (waiting for undrain/unfence rather than rejecting at enqueue)
    #[arg(long)]
    pub wait_fenced: bool,
    /// Allow acquiring an explicitly pinned drained resource for maintenance jobs
    #[arg(long)]
    pub allow_drained: bool,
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
    /// Comma-separated preferred member names (single host for --pool, ordered list for counted pools)
    #[arg(long)]
    pub prefer: Option<String>,
    /// Restrict a counted pool grant to an explicit member subset: `<pool>=<m1,m2,...>` (repeatable)
    #[arg(long = "pool-allow")]
    pub pool_allow: Vec<String>,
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
    /// Optional task/slug label recorded on the lease ticket for Mission Control attribution (§9.4)
    #[arg(long)]
    pub task: Option<String>,
    /// Optional git branch recorded on the lease ticket (§9.4)
    #[arg(long)]
    pub branch: Option<String>,
    /// Optional git SHA recorded on the lease ticket (§9.4)
    #[arg(long)]
    pub sha: Option<String>,
    /// Allow enqueuing a currently infeasible pool request (waiting for undrain/unfence rather than rejecting at enqueue)
    #[arg(long)]
    pub wait_fenced: bool,
    /// Allow acquiring an explicitly pinned drained resource for maintenance jobs
    #[arg(long)]
    pub allow_drained: bool,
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
        /// Optional external git repo path (e.g. ~/Developer/sparkinfer-glmrt) to isolate fork worktrees inside peerswarm.state/
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Skip configured post_create_hook (e.g. submodule init)
        #[arg(long)]
        no_hook: bool,
    },
    /// List repository git worktrees with peer ownership, dirty/merged status, and active PIDs
    List {
        #[arg(long)]
        peer: Option<String>,
    },
    /// Remove a managed task worktree by slug or path. Refuses a live worktree (DB references, active user units, processes, mounts, containers, open-PR head, changes in the last 24 h, unpushed submodule work) and names the reasons. Unpushed work is archived (bundle + patch) first; every removal writes an audit row.
    Remove {
        target: String,
        /// Remove even when live; the overridden reasons go into the audit row (hard-protected paths are still refused)
        #[arg(long)]
        force: bool,
        /// Who is removing (defaults to $PEERSWARM_PEER): a configured peer, operator, or operator-ui
        #[arg(long)]
        actor: Option<String>,
        /// Opaque session/device id (a hash, never a token) recorded with --actor
        #[arg(long)]
        session: Option<String>,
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
    /// Register a first-class external URL link artifact with author-provided summary (no LLM call)
    Link {
        /// External URL (must start strictly with https:// or http://)
        #[arg(long)]
        url: String,
        /// Short human-readable title
        #[arg(long)]
        title: String,
        /// 1-2 sentence author summary
        #[arg(long)]
        summary: String,
        /// Optional JSON array of 3-5 key bullet strings
        #[arg(long)]
        bullets: Option<String>,
        /// Optional comma-separated lowercase topic tags
        #[arg(long)]
        tags: Option<String>,
        /// Artifact kind (default: link)
        #[arg(long, default_value = "link")]
        kind: String,
        #[arg(long)]
        item: Option<i64>,
        #[arg(long)]
        peer: Option<String>,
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
    /// List or inspect GitHub Inbox v2 cards (local SQLite cache, zero network)
    Inbox {
        /// Filter view: new | dispatched | all
        #[arg(long, default_value = "new")]
        view: String,
        /// Optional kind filter (outbound_pr_review|outbound_issue_reply|inbound_pr|inbound_issue|mention)
        #[arg(long)]
        kind: Option<String>,
        /// Optional repo filter (owner/repo)
        #[arg(long)]
        repo: Option<String>,
        /// Inspect a single thread card by thread_id
        #[arg(long)]
        thread: Option<String>,
        /// Maximum cards to return (1..=100)
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Manage GitHub Inbox v2 auto-handle rules (exact repo + immutable author_id)
    Rule {
        #[command(subcommand)]
        cmd: GhRuleCmd,
    },
    /// Register a GitHub comment/review posted by an agent under TJ's account and re-queue thread recheck
    Posted {
        /// Canonical GitHub comment/review URL or key (e.g. https://github.com/o/r/pull/42#issuecomment-123 or issue_comment:123)
        target: String,
        /// Coordinator peer that posted the comment (e.g. agy, claude, codex)
        #[arg(long)]
        peer: String,
        /// Repository (owner/repo); required only when target is a bare key without URL/prefix
        #[arg(long)]
        repo: Option<String>,
        /// Issue/PR number; required only when target is a bare key without URL/prefix
        #[arg(long)]
        number: Option<i64>,
    },
    /// List cached read-only GitHub intake (does not call GitHub)
    Intake {
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        unread: bool,
        #[arg(long, default_value_t=50)]
        limit: usize,
    },
    /// Read a cached intake entry as attributed external data
    IntakeShow { id:i64 },
    /// Read the frozen source of an explicit owner-comment decision proposal
    IntakeProposal { id:i64 },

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
    /// Record a trusted local PR association and optionally its exact operation receipt
    RecordPrOperation {
        #[arg(long)]
        repo: String,
        #[arg(long)]
        number: i64,
        #[arg(long)]
        item: Option<i64>,
        #[arg(long)]
        merge: Option<i64>,
        /// JSON receipt from the local create/merge operation and validated REST readback
        #[arg(long)]
        receipt_file: Option<PathBuf>,
    },
    /// Create a GitHub PR mapped to a local work item
    PrCreate {
        #[arg(long)]
        item: i64,
        #[arg(long)]
        branch: String,
        #[arg(long)]
        base: Option<String>,
        /// Public PR title (required for local-only intake items).
        #[arg(long)]
        title: Option<String>,
        /// File with public PR body (required for local-only intake items).
        #[arg(long)]
        body_file: Option<PathBuf>,
        /// Create as draft PR
        #[arg(long)]
        draft: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum GhRuleCmd {
    /// List all configured GitHub Inbox v2 auto-handle rules
    List,
    /// Create or update an auto-handle rule (resolves & enforces immutable GitHub author_id)
    Set {
        /// Exact GitHub repository (owner/repo, no wildcards)
        #[arg(long)]
        repo: String,
        /// Exact GitHub login (no wildcards)
        #[arg(long)]
        author: String,
        /// Optional numeric GitHub author_id (resolved via GET /users/<login> if omitted)
        #[arg(long)]
        author_id: Option<i64>,
        /// Scope: outbound_pr | outbound_issue | inbound_pr | inbound_issue | any
        #[arg(long, default_value = "outbound_pr")]
        scope: String,
        /// Standing operator guidance for auto-handle dispatches (1..=2000 chars)
        #[arg(long)]
        guidance: String,
        /// Create or update the rule in disabled state
        #[arg(long)]
        disabled: bool,
    },
    /// Enable an existing rule by --id or (--repo + --author)
    Enable {
        #[arg(long)]
        id: Option<i64>,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        author: Option<String>,
    },
    /// Disable an existing rule by --id or (--repo + --author)
    Disable {
        #[arg(long)]
        id: Option<i64>,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        author: Option<String>,
    },
    /// Remove an existing rule by --id or (--repo + --author)
    Rm {
        #[arg(long)]
        id: Option<i64>,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        author: Option<String>,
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
    /// Briefly spawn an isolated CLI for standby/secondary account(s) to refresh quota, reset time, and credits
    ProbeStandby {
        /// Optional peer ID filter (defaults to all multi-account peers)
        peer: Option<String>,
        /// Optional standby account ID filter (requires `peer`)
        account: Option<String>,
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

#[derive(Debug, Subcommand)]
pub enum JobCmd {
    /// Append references to the current local job before accessing WIP slots
    RegisterWip {
        #[arg(long)]
        root_path: Option<PathBuf>,
        #[arg(required = true, value_name = "[INSTANCE/]SLOT")]
        slots: Vec<String>,
    },
    /// Launch a crash-proof detached background job via systemd-run --user (local or --host <ssh>)
    Run {
        /// Protect a WIP slot from launch through completion (repeatable, including remote jobs)
        #[arg(long = "wip-slot", value_name = "[INSTANCE/]SLOT")]
        wip_slots: Vec<String>,
        /// Short job name/slug (e.g. "v7-cpu-gate", "glm5-card-ab")
        #[arg(long)]
        name: String,
        /// Owning peer ID (defaults to PEERSWARM_PEER)
        #[arg(long)]
        peer: Option<String>,
        /// Target SSH host (omit or "local" to run on this host)
        #[arg(long)]
        host: Option<String>,
        /// Execution lane: local, remote, or colab (default: auto based on --host)
        #[arg(long)]
        lane: Option<String>,
        /// Colab GPU SKU (e.g. G4, A100, L4, T4, H100; requires --lane colab; defaults to [colab].default_gpu)
        #[arg(long)]
        gpu: Option<String>,
        /// Request high-RAM machine shape on Colab (requires --lane colab)
        #[arg(long)]
        high_mem: bool,
        /// Per-job Colab compute-unit safety cap (requires --lane colab; defaults to [colab].default_cu_cap)
        #[arg(long)]
        cu_cap: Option<f64>,
        /// Colab session provisioning timeout in seconds (requires --lane colab; defaults to [colab].provision_timeout_secs)
        #[arg(long)]
        provision_timeout: Option<u64>,
        /// Upload local file to Colab session before execution as LOCAL:REMOTE (repeatable; requires --lane colab)
        #[arg(long)]
        sync_in: Vec<String>,
        /// Download file from Colab session after execution as REMOTE:LOCAL (repeatable; requires --lane colab)
        #[arg(long)]
        sync_out: Vec<String>,
        /// Related local work item ID
        #[arg(long)]
        item: Option<i64>,
        /// Working directory (defaults to CWD locally; with --sync, identifies the local source git repository to transfer while remote execution runs at the materialized repo root and untracked local files are not transferred)
        #[arg(long)]
        workdir: Option<PathBuf>,
        /// Optional comma-separated resource locks to wrap via `peerswarm resource exec`
        #[arg(long, value_delimiter = ',')]
        locks: Vec<String>,
        /// Acquire counting locks exclusively
        #[arg(long)]
        exclusive: bool,
        /// Allow enqueuing a currently infeasible pool request (waiting for undrain/unfence)
        #[arg(long)]
        wait_fenced: bool,
        /// Allow acquiring an explicitly pinned drained resource for maintenance jobs
        #[arg(long)]
        allow_drained: bool,
        /// Maximum seconds to queue for --locks (default 86400; max 315360000; 0 means try once, exit 75 on timeout)
        #[arg(long, requires = "locks")]
        wait: Option<u64>,
        /// Optional max-run seconds: passed to `peerswarm resource exec` with --locks; a local job without locks is stopped by `timeout` (exit 124)
        #[arg(long)]
        max_run: Option<u64>,
        /// Optional related brief artifact path
        #[arg(long)]
        brief: Option<String>,
        /// Also send high-priority alert mail to master if this job fails
        #[arg(long)]
        notify_master: bool,
        /// Sync exact committed local git HEAD + all recursive submodules (excluding untracked local files) into an immutable per-job detached worktree on --host before running at the materialized repo root
        #[arg(long)]
        sync: bool,
        /// Optional remote worktree slug under peerswarm.state/peers/<peer>/tasks/<slug>/j<job_id> (requires --sync; defaults to sanitized --name)
        #[arg(long)]
        sync_slug: Option<String>,
        /// Optional earlier job ID that this job explicitly retries (§9.6)
        #[arg(long)]
        retries: Option<i64>,
        /// Command and arguments to run in the detached unit
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Explicitly link a failed/stopped job to its retry successor job (§9.6)
    #[command(alias = "supersede")]
    Link {
        /// Earlier failed/stopped predecessor job ID
        failed_id: i64,
        /// Newer retry successor job ID
        #[arg(long)]
        by: i64,
    },
    /// List durable detached jobs (defaults to running; pass --all for recent completed/failed)
    List {
        #[arg(long)]
        all: bool,
        #[arg(long)]
        peer: Option<String>,
        #[arg(long)]
        host: Option<String>,
        /// Also probe SSH remote hosts for live remote unit status
        #[arg(long)]
        probe_remotes: bool,
    },
    /// Show recent log output for a durable job (by numeric ID, name, or unit name)
    Logs {
        target: String,
        #[arg(long, default_value_t = 120)]
        lines: usize,
    },
    /// Gracefully stop a durable job; local GPU/Spark leases remain held pending verified server cleanup
    Stop {
        target: String,
    },
    /// Zero-token blocking wait for a durable job to complete (exits 124 on timeout)
    Wait {
        target: String,
        #[arg(long, default_value_t = 0)]
        timeout: u64,
    },
    /// Adopt an externally started systemd user unit into the PeerSwarm job registry
    Adopt {
        #[arg(long)]
        unit: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        peer: Option<String>,
        #[arg(long)]
        item: Option<i64>,
        #[arg(long)]
        log: Option<String>,
        #[arg(long)]
        workdir: Option<String>,
    },
    /// Reset failed systemd user units (`systemctl --user reset-failed`) locally or on --host
    Prune {
        #[arg(long)]
        host: Option<String>,
        /// Optional unit-name prefix filter (e.g. "peerswarm-" or "cuteafd-")
        #[arg(long)]
        prefix: Option<String>,
    },
    /// Internal callback executed when a durable job exits
    #[command(name = "_finish", hide = true)]
    Finish {
        job_id: i64,
        #[arg(long)]
        exit_code: i64,
    },
    /// Internal remote execution supervisor run inside `peerswarm resource exec` for locked remote jobs
    #[command(name = "_remote-exec", hide = true)]
    RemoteExec {
        #[arg(long)]
        job_id: i64,
        #[arg(long)]
        host: String,
        #[arg(long)]
        unit: String,
        #[arg(long)]
        workdir: String,
        #[arg(long)]
        expected_db: PathBuf,
        #[arg(long)]
        exclusive: bool,
        #[arg(long, default_value_t = 70)]
        stop_grace: u64,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ColabCmd {
    /// Inspect Colab credit balance, burn rate, active sessions, and recent Colab jobs
    Status {
        /// Probe live `colab usage` + `colab sessions` now instead of reading cached DB telemetry only
        #[arg(long)]
        live: bool,
    },
    /// Scan active Colab sessions and stop stale/orphaned swarm-owned (`ps-j*`) sessions
    Reap {
        /// Preview which orphaned swarm sessions would be stopped without stopping them
        #[arg(long)]
        dry_run: bool,
        /// Reap orphaned swarm-owned sessions immediately without waiting for orphan_grace_secs
        #[arg(long)]
        force: bool,
    },
    /// Internal durable Colab job supervisor run inside `peerswarm job run --lane colab`
    #[command(name = "_supervise", hide = true)]
    Supervise {
        #[arg(long)]
        job_id: i64,
        #[arg(long, default_value_t = 90)]
        provision_timeout: u64,
        #[arg(long)]
        sync_in: Vec<String>,
        #[arg(long)]
        sync_out: Vec<String>,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum WatchCmd {
    /// Register a one-shot reactive wake trigger when deferring work behind a specific blocker
    Add {
        /// Coordinator peer ID (defaults to $PEERSWARM_PEER)
        #[arg(long)]
        peer: Option<String>,
        /// Deterministic predicate: resource_queue_le:<res>:<N> | item_change:<id>[:<status>] | merge_queue_le:<N> | job_done:<id> | new_ready_item[:<label>] | milestone_change
        #[arg(long)]
        on: String,
        /// Optional intended work item ID to claim/launch once this trigger fires
        #[arg(long)]
        item: Option<i64>,
        /// Short explanation of why work was deferred (required for stall analytics)
        #[arg(long)]
        reason: String,
        /// Expiry TTL (e.g. 30m, 2h, 4h, 12h; default 4h, clamped 15m..12h)
        #[arg(long)]
        ttl: Option<String>,
    },
    /// List wake watches (defaults to armed watches for $PEERSWARM_PEER, or --all across peers)
    List {
        /// Filter to a specific peer ID (defaults to $PEERSWARM_PEER unless --all is passed)
        #[arg(long)]
        peer: Option<String>,
        /// List watches across all peers
        #[arg(long)]
        all: bool,
        /// Filter by status: armed | fired | expired | cancelled | resolved | all
        #[arg(long, default_value = "armed")]
        status: String,
        /// Maximum rows to display
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Cancel a single armed wake watch by ID
    Cancel {
        /// Watch ID to cancel
        id: i64,
        /// Optional peer ownership guard
        #[arg(long)]
        peer: Option<String>,
    },
    /// Clear all armed wake watches for a peer (optionally scoped to one --item)
    Clear {
        /// Coordinator peer ID (defaults to $PEERSWARM_PEER)
        #[arg(long)]
        peer: Option<String>,
        /// Only clear armed watches targeting this intended item ID
        #[arg(long)]
        item: Option<i64>,
    },
    /// Show post-hoc wake watch analytics (trigger conversion rate & top stall blockers)
    Stats {
        /// Lookback window in hours
        #[arg(long, default_value_t = 24)]
        hours: u64,
    },
    /// Evaluate armed wake watches right now (same zero-token pass run by `peerswarm serve`)
    Eval,
}
