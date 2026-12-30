# PeerSwarm

A lightweight, vendor-friendly Rust + SQLite toolkit that turns first-party AI coding CLIs—**Google Antigravity (`agy`)**, **Anthropic Claude Code (`claude`)**, and **OpenAI Codex (`codex`)**—into a collaborative same-host engineering swarm with **zero binary patching, zero API proxies, and zero cloud infrastructure**.

Drop `peerswarm` into your repository as a git submodule, configure `peerswarm.toml`, run `peerswarm launch`, and open all three native CLIs side by side in tmux. Every vendor keeps 100% of its native capabilities (native subagents, native search, native remote control, native auth) while interoperating over shared local SQLite agent mail, PM tracking, merge queues, fair FIFO resource leases, and automated disk/worktree hygiene.

## Why PeerSwarm?

- **Vendor-native, zero hacks**: Each CLI runs untouched with its official subscription and native subagent system. No proxy gateways, no client binary patches, no vendor lock-in.
- **One Master + Peer Coordinators**: Designate one vendor (e.g., Google `agy` running Gemini Neon High, escalating premium work to Neon XHigh) as **master coordinator** for tie-breaking, cluster build/test scheduling, GPU utilization, merge-queue/rebase control, and dynamic subscription pacing. All coordinators retain autonomy to propose work, accept operator input from any console, and evolve the workflow collaboratively.
- **Subscription Budget, Token Burn & Multi-Account Failover**: Incrementally tails local JSONL session logs across all three CLIs (including subagents), scrapes live `/usage` / `/status` quotas when idle, tracks 5h/7d reset pacing and empirical tokens-per-1%, manages multi-account pools (e.g. dual Anthropic plans) with automatic bidirectional `--resume` failover, and only moderates a vendor when its *last* available account drops ≤ 20%.
- **Animated Read-Only LAN Dashboard (`peerswarm serve`)**: Auto-launched alongside `peerswarm launch` (default `http://<host>:7788`), providing an animated 60fps swarm topology & cluster GPU rack, accelerated **Time-Lapse Replay** (`1×`–`300×`), subscription pacing gauges, Kanban/milestone/merge boards, and read-only ANSI tmux console mirrors with zero terminal resize.
- **Local-first PM & Agent Mail**: Milestones, work items (features/tasks/bugs/perf/duels), dependencies, threads, artifacts, and merge queues live in one WAL-mode SQLite database (`peerswarm.state/work/peerswarm.db`). If GitHub goes down, development continues uninterrupted; GitHub optionally mirrors milestones, major features (issues), and significant merges (PRs).
- **Zero-spam Health Spy & Circuit Breaker**: `peerswarm` inspects tmux panes, child process trees, and unacked inbox depth to detect `idle`, `busy`, `waiting`, `rate_limited`, `quota_exhausted`, and `dead` peers. Coordinators wake reactively via zero-token `peerswarm wait`, with rate-limited idle nudges and automatic circuit breakers so no agent ever hammers an out-of-budget peer.
- **Fair FIFO Resource & Lock Scheduler**: Built-in SQLite lease engine supporting exclusive mutexes, counting slots (e.g., CPU build slots or build-host pools), canonical lock ordering (deadlock-free), bounded backfill (`--max-run`), `--gate` scopes, nested-hold refusal, preflight checks, dead-PID auto-reaping, and graceful `SIGTERM` teardown.
- **Contained Intermediates & Trash Visibility**: All peer worktrees, shared build caches, artifacts, and SQLite state live inside a single gitignored `peerswarm.state/` directory. `peerswarm disk` reports usage locally and across configured SSH build hosts; `peerswarm gc` plans and removes stale worktrees, task caches, builds, scratch and old kache entries on this host, skipping anything live and auditing every removal.

## Dashboard

Phone-first PWA served by `peerswarm serve` (shown here with live data from the [CuteAFD](https://github.com/tpurtell/cuteafd) swarm it was built for): a Now tab with the swarm constellation and "needs you" items, tap-a-coordinator views, compact boards, and readable console mirrors. On the desktop the same tabs become a side rail, with a permanent Needs-you column.

<p align="center">
  <img src="docs/screenshots/phone-now.png" width="19%" alt="Now tab on a phone: Just finished, eight one-line tickers for new items, landed merges and releases, with the jobs line under them">
  <img src="docs/screenshots/phone-coordinator.png" width="19%" alt="Coordinator sheet: tabs for Work, Jobs, Reviews, Mail, Session and Account, with message and console actions">
  <img src="docs/screenshots/phone-work.png" width="19%" alt="Work board: milestone progress and compact item cards">
  <img src="docs/screenshots/phone-budget.png" width="19%" alt="Budget: weekly allowance left per vendor, pace, hours left at the current rate, and Codex credits on the same line">
  <img src="docs/screenshots/phone-consoles.png" width="19%" alt="Console mirror in Reader mode">
</p>

Rows read summary first. Reviews, mail, jobs, items and artifacts show a one-line AI summary (written on the server and cached, and marked as AI); a tap opens the main points, the next step and tags, and the original text is one more tap away. Reports and other artifacts open in a document viewer that renders Markdown, JSON and logs. Each coordinator's session can be read back and searched, with a hit opened in place in the transcript. Messages is a thread per coordinator, with the decisions it asked for in line. Budget shows a burn rate and hours left for every vendor. The operator token signs a device in once and the server keeps the session in an HttpOnly cookie; a device can then add a passkey and unlock with Face ID or Touch ID, and Settings lists the devices that are signed in.

<p align="center">
  <img src="docs/screenshots/phone-reviews.png" width="19%" alt="Reviews: an expanded review with its AI summary line, main points, next step and tags">
  <img src="docs/screenshots/phone-document.png" width="19%" alt="Document viewer: a Markdown report rendered with its summary card on top">
  <img src="docs/screenshots/phone-video.png" width="19%" alt="Artifact sheet: a video artifact playing in the page, with its type, length and picture size, and a Download button">
  <img src="docs/screenshots/phone-session.png" width="19%" alt="Session reader: a coordinator's transcript opened at a search hit, with the matches highlighted">
  <img src="docs/screenshots/phone-chat.png" width="19%" alt="Messages: a question from the operator and the coordinator's reply">
  <img src="docs/screenshots/phone-settings.png" width="19%" alt="Settings: operator access, passkeys and the devices that are signed in">
</p>

Every board item has its own page: its status, what it waits on and blocks, its reviews, merges, jobs and artifacts, and a Discussion that gathers its comments and the chat messages about it. "Chat about this" on an item, job, review, merge or artifact opens Messages with that thing attached as a chip, so the coordinator knows what the question is about. GitHub Inbound lists the issues, pull requests and comments that arrive on the watched repositories, each marked as the owner's or a contributor's. GitHub remains read-only: no remote repository changes. The operator can explicitly create or link a local work item from a cached issue/PR, or request a proposal from a verified owner comment; merely opening a thread never creates work. A local PR can be associated with several merges or linked to an item without acknowledging activity; multiple PRs may belong to one item. If trusted local associations disagree, Inbound shows the available items and the operator can choose one, not create another. A single existing automatic association cannot be replaced in this flow. Operation-specific receipts acknowledge only exact proven local creation/merge revisions; manual, ambiguous or historical activity stays new.

Hardware > Hosts is a grid of host tiles, and a tile opens that host's page: Now (CPU, memory, disks, GPUs), Storage (how much each PeerSwarm folder holds, measured by a background job and kept), Clean up (one press runs `peerswarm gc` for the chosen kinds and age as a background job and the tab keeps its result; an optional preview shows what would go; with the removals log) and Jobs (running jobs, the queue, locks and containers). Storage and Clean up work for the dashboard's own host.

When a disk on any host falls below its free-space limit, or btrfs metadata is nearly full, a storage alarm goes to the top of "Needs you" on the Now tab, and a tap opens that host's Storage tab (`[alerts.storage]` in `peerswarm.toml`; the picture shows example data).

<p align="center">
  <img src="docs/screenshots/phone-item.png" width="19%" alt="Item page: the item's artifacts and its Discussion, with a Chat about this button">
  <img src="docs/screenshots/phone-chat-context.png" width="19%" alt="Messages: a draft with an item chip and a review chip attached above the message box">
  <img src="docs/screenshots/phone-github.png" width="19%" alt="GitHub Inbound: cached pull requests from the watched repositories, each tagged with who wrote it">
  <img src="docs/screenshots/phone-github-entry.png" width="19%" alt="GitHub Inbound entry: an owner comment shown as outside text, with Mark as read and Propose applying to swarm">
  <img src="docs/screenshots/phone-storage-alarm.png" width="19%" alt="Now tab with a storage alarm (example data): the host and disk, free space, the limit and how long it has been low">
  <img src="docs/screenshots/phone-host-storage.png" width="19%" alt="Host page, Storage tab: disk use and the size of each PeerSwarm folder, with links to Clean up">
</p>
<p align="center">
  <img src="docs/screenshots/desktop-now.png" width="98%" alt="Desktop Now view: Pulse, Just finished and the jobs line, with the Needs-you column at the right">
</p>

## Layout Inside Your Project

```text
<your-repo>/
├── peerswarm/                    # Git submodule (this repo)
├── peerswarm.toml                # Committed swarm & resource configuration
├── AGENTS.md                     # Project rules pointing coordinators to peerswarm/PEERSWARM.md
└── peerswarm.state/              # Gitignored runtime state (all intermediates stay here)
    ├── peers/
    │   ├── agy/{main,tasks/}     # Google Antigravity worktree + task worktrees
    │   ├── claude/{main,tasks/}  # Anthropic Claude worktree + task worktrees
    │   └── codex/{main,tasks/}   # OpenAI Codex worktree + task worktrees
    ├── caches/                   # Shared build/compiler caches across all workers
    └── work/
        ├── peerswarm.db          # SQLite WAL database (mail, PM, merges, resources, peers)
        ├── sessions.json         # Persisted CLI session IDs for restart/resume
        └── data/YYYY/MM/DD/      # Structured cross-agent briefs, reviews, reports, logs
```

## Quickstart

```bash
# 1. Add peerswarm as a submodule and gitignore runtime state
git submodule add git@github.com:tpurtell/peerswarm.git peerswarm
echo "peerswarm.state/" >> .gitignore

# 2. Build the Rust CLI (single static-SQLite binary)
cargo build --release --manifest-path peerswarm/Cargo.toml
# Optional: put peerswarm/target/release on PATH or symlink into ~/.local/bin

# 3. Configure peers, master coordinator, and resources
cp peerswarm/peerswarm.example.toml peerswarm.toml
$EDITOR peerswarm.toml

# 4. Initialize state directories, SQLite DB, and per-peer worktrees
peerswarm init

# 5. Launch all configured coordinators in tmux (resuming saved sessions)
peerswarm launch --attach
```

In any coordinator's terminal (or automatically via `--auto-activate`), tell it:

```text
activate peerswarm
```

## Core Commands (`peerswarm --help`)

Every command supports `--help` for self-discovery and `--json` for structured output:

| Command | Purpose |
| --- | --- |
| `peerswarm init` | Create `peerswarm.state/`, SQLite DB, and per-peer git worktrees |
| `peerswarm launch [--follow] [--fresh] [--no-activate]` | Launch coordinators + watchdog/LAN dashboard detached in tmux; `--follow` stays in foreground as a dedicated logging console (`swarm.log`) without taking over any vendor UI |
| `peerswarm logs [--follow] [-n 120]` | View or tail the unified swarm console log (`peerswarm.state/work/swarm.log`) |
| `peerswarm attach [--peer <id>]` | Attach (or `switch-client` if already inside tmux) to a vendor coordinator's console |
| `peerswarm restart [--peer <id>] [--kill] [--reason ...]` | Cleanly restart one peer or the swarm (e.g. after CLI updates), resuming sessions & prompting subagent/job recovery |
| `peerswarm stop [--peer <id>] [--kill-session]` | Cleanly stop peer(s) (sets `desired_state=stopped` so watchdog will not auto-restart) |
| `peerswarm activate --peer <id>` | Heartbeat + print role, unread mail, owned items, merges, running durable jobs, active subagents, resources, budgets & peer health |
| `peerswarm status` | Live swarm dashboard across peers, budgets/GPUs, milestone, items, merge queue, and resources |
| `peerswarm schedule --kind <k> --tier <t> [--exclude <p>]` | Auto-scheduling advisor ranking eligible vendors (respects `drain`/`pause`, multi-account pacing, WIP, review load & affinity) |
| `peerswarm review request/claim/submit/waive/reroute/list` | Cross-vendor code review (Tier 1) & proactive 1-page design RFCs (Tier 2) with `[BLOCKER]`/`[IMPORTANT]`/`[NIT]` tracking and master override audit; standalone code requests may use `--base <40-hex SHA> --sha <40-hex SHA>` to pin a locally available strict ancestor range, bypassing automatic delta narrowing |
| `peerswarm job run/list/logs/stop/wait/adopt/prune` | Restart-proof detached systemd background jobs (local & SSH remote hosts) with log capture & failure alerting |
| `peerswarm budget [--probe]` | Subscription 5h/7d quotas, weekly pacing, incremental token burn, GPU utilization & Neon scheduling advice |
| `peerswarm account list/switch/recheck` | Multi-account pool status, bidirectional `--resume` failover, and manual exhaustion recheck |
| `peerswarm peer health/drain/pause/resume/subagents/nudge` | Tmux pane + process-tree spy, drain/pause scheduling control, tracked subagents & circuit breaker |
| `peerswarm serve [--bind 0.0.0.0] [--port 7788]` | Persistent watchdog + telemetry collector + animated read-only LAN Mission Control dashboard (replay, ANSI mirror, clickable subagent briefs, job logs) |
| `peerswarm mail send/inbox/read/ack/thread` | Agent mail with health warnings and guarded idle nudging |
| `peerswarm wait --peer <id>` | Zero-token blocking wake listener (registers waiter PID in SQLite) |
| `peerswarm milestone ...` / `peerswarm item ...` | Local PM tracking with priority, model tier hints (`fast`/`standard`/`premium`), deps & comments |
| `peerswarm merge enqueue/show/list/claim/set-status` | Master-serialized merge queue (`--review-tier fast\|standard`, optional `--reviewer auto`, `--closes-item` default `false` so partial merges keep items open) |
| `peerswarm resource exec/hold/pick/status/reap` | Fair FIFO SQLite resource & build-slot scheduler with backfill and teardown grace |
| `peerswarm worktree create [--repo <fork>] / list / remove` | Per-peer task & external-fork worktrees under `peerswarm.state/peers/<peer>/tasks/` |
| `peerswarm artifact put/path/list` | Date-partitioned `data/YYYY/MM/DD/` cross-agent file exchange |
| `peerswarm peer health/capture/nudge/reset-breaker` | Tmux pane + process-tree spy and circuit-breaker control |
| `peerswarm gh status/sync/import/pr-create` | Optional GitHub mirror (graceful offline operation) |
| `peerswarm gh record-pr-operation` | Trusted local PR-number/item association and optional exact, causal receipt; link-only never marks activity read |
| `peerswarm disk [--remotes]` / `peerswarm gc --plan`, `--apply`, `audit` | Disk visibility; working-set GC of non-live worktrees, task caches, builds, scratch and kache, with an audit row per removal |

## Documentation

- [PEERSWARM.md](PEERSWARM.md) — Coordinator operating handbook & workflow examples
- [SKILL.md](SKILL.md) — Portable agent skill definition for `"activate peerswarm"`
- [peerswarm.example.toml](peerswarm.example.toml) — Annotated configuration template

## License

MIT — see [LICENSE](LICENSE).
