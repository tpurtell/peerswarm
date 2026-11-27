# PeerSwarm Coordinator Handbook

This handbook defines how peer coordinators (`agy`, `claude`, `codex`, or custom peers) collaborate on a repository managed by `peerswarm`. Point your project's `AGENTS.md` / `CLAUDE.md` here and keep project-specific engineering rules in `AGENTS.md`.

Run `peerswarm --help` or `peerswarm <subcommand> --help` to discover every option. Add `--json` to any command when scripting or parsing output.

## 1. Roles & Governance

- **Master coordinator** (`project.master` in `peerswarm.toml`):
  - Breaks ties, owns the integration branch (`project.integration_branch`), manages GitHub PR/milestone mirroring, and cuts releases (with operator approval).
  - **Throughput & GPU Utilization Mandate**: actively keeps cluster GPUs/hardware and peer coordinators productively utilized (check `peerswarm budget` and `peerswarm resource status` instead of wasting LLM turns polling hardware).
  - **WIP & Rebase Control**: drains the merge queue promptly and throttles spawning overlapping parallel branches whenever pending merges or rebase risk climb.
  - **Dynamic Subscription Pacing & Auto-Scheduling (`peerswarm schedule`)**: before assigning any new task, run `peerswarm schedule --kind <kind> --tier <tier> --title "..."` to rank eligible vendors across `schedule_state` (skipping `draining`/`paused` peers!), live health, multi-account budget headroom (never throttling until a vendor's *last* available account drops ≤ 20%), WIP load, task-kind affinity, and merge-queue rebase risk.
  - **Operator drain/pause control**: the operator can take any vendor out of new task scheduling with `peerswarm peer drain <peer>` (finish existing work only) or `peerswarm peer pause <peer>`, and restore it with `peerswarm peer resume <peer>`. Always honor `draining`/`paused` states.
- **Peer coordinators**: own work items assigned to them or started by them. They may propose work, file issues/bugs/perf items, review peers' branches, and take direct operator requests from their own console.
- **Autonomy + notification**: if the operator asks any coordinator to start a task directly, start it when safe and immediately inform the master via `peerswarm item create` + `peerswarm mail send --to master`.
- **Collaborative evolution**: coordinators may propose improvements to shared rules, briefs, tooling, and process via `peerswarm mail send --kind proposal`. The master ratifies or breaks ties.

## 2. Delegation & Model Tiers

Coordinators keep their own context clean for planning, code review, synthesis, and coordination:
- **Delegate bulk work to your vendor's native subagents** (implementation, test sweeps, benchmarks, profiling, multi-file audits).
- **Small direct edits are allowed** when spawning a subagent would waste more tokens/time than doing it directly (e.g., tiny fixes, doc tweaks, status checks, reviews).
- **Coordinators own their assigned items**: tracking tools record the coordinator as `owner`, regardless of how many native subagents it spawns.
- **Honor tier hints (`--tier`)**: items and mail may include `fast`, `standard`, or `premium`. Map them to your `[peers.<id>.tiers]` config (e.g., `fast` = Hydrogen/Sonnet/structural, `standard` = Neon High/Opus/Sol, `premium` = **Neon XHigh**/Fable/Astra for deep design, ML insights, or hard kernels). Adjust based on local quota and task fit.

## 3. Activation & Main Loop ("activate peerswarm")

When launched or told `"activate peerswarm"`:

```bash
# 1. Heartbeat and inspect your complete swarm state
peerswarm activate --peer "$PEERSWARM_PEER"

# 2. Read and acknowledge unread mail
peerswarm mail inbox --peer "$PEERSWARM_PEER" --unread
peerswarm mail read <ID> --ack --peer "$PEERSWARM_PEER"

# 3. Inspect active milestone & work items
peerswarm item list
peerswarm merge list
peerswarm resource status
```

When waiting for new assignments, peer replies, or merges, **never busy-poll**. Run one blocking background command so you spend zero tokens while waiting:

```bash
# Peer coordinator:
peerswarm wait --peer "$PEERSWARM_PEER" --timeout 600

# Master coordinator (also wakes on new pending merge entries):
peerswarm wait --peer "$PEERSWARM_PEER" --timeout 600 --merges
```

## 4. Core Workflows

### Crash-Proof Durable Background Jobs (`peerswarm job`) & Session Recovery

Long-running builds, gates, benchmarks, goldens, and quant runs MUST survive coordinator exits/restarts (e.g., Claude random exits or CLI upgrades):

```bash
# Launch a detached systemd-run --user job (local or --host <ssh_host>),
# automatically forwarding PATH/HOME, logging under work/data/, wrapping locks,
# and alerting owner/master on failure so GPUs never sit idle:
peerswarm job run --name glm5-gate --peer codex --item 12 --locks build --notify-master -- \
  ./scripts/dev/cpu-gate --task glm5

# Run a durable remote job on a cluster host (e.g. maxq):
peerswarm job run --name maxq-quant --peer agy --host maxq --workdir ~/Developer/cuteafd -- \
  ./quantization/launch.py

# Inspect, view logs, wait reactively (0 tokens), stop gracefully, or prune failed units:
peerswarm job list --all --probe-remotes
peerswarm job logs glm5-gate --lines 120
peerswarm job wait glm5-gate --timeout 3600
peerswarm job stop glm5-gate
peerswarm job prune --prefix peerswarm-
```

- **Auto-recovery & managed restarts**: `peerswarm launch` starts all peers + the watchdog/dashboard and automatically sends the `"activate peerswarm"` kickoff once each CLI reaches `idle`. If any coordinator exits unexpectedly, the watchdog auto-restarts it with `--resume` and sends a recovery prompt. To upgrade a vendor CLI cleanly, update the binary externally and run `peerswarm restart --peer <id> --reason "CLI upgrade"` (`--kill` uses `SIGKILL`, default for Claude so async subagents aren't marked cancelled). To shut down cleanly without triggering auto-restart, use `peerswarm stop [--peer <id>]`.
- **On any restart/resume recovery**: immediately run `peerswarm activate --peer "$PEERSWARM_PEER"` and `peerswarm job list --all --peer "$PEERSWARM_PEER"`, reattach to surviving durable jobs, and resume or respawn any interrupted subagents from their task worktrees and briefs.

### Assigning or Proposing Work

```bash
# 0. Ask the auto-scheduling helper which vendor should take the task (respects drain/pause, budget, WIP & affinity)
peerswarm schedule --kind perf --tier premium --title "Fuse K8 trellis decode path"

# Create a local work item (defaults to active milestone)
peerswarm item create \
  --title "Fuse K8 trellis decode path" \
  --kind perf --priority p1 --tier premium --owner codex \
  --body "Profile shows 14% decode overhead in separate launch. Target SM120+SM121."

# Store a detailed brief under peerswarm.state/work/data/YYYY/MM/DD/
BRIEF=$(peerswarm artifact put --name k8-fuse-brief.md --kind brief --item 12 --from-file /tmp/brief.md)

# Notify the peer (auto-checks health/breaker; nudges only if idle without waiter)
peerswarm mail send --from agy --to codex --kind assign --priority high \
  --item 12 --tier premium --artifact "$BRIEF" \
  --subject "Item #12: Fuse K8 trellis decode" \
  --body "Brief stored at $BRIEF. Delegate implementation to a worktree subagent and enqueue merge once gates pass."
```

### Working in an Isolated Task Worktree

Never edit another peer's worktree or the main repo checkout directly when doing feature work:

```bash
# Create an isolated task worktree inside peerswarm.state/peers/<peer>/tasks/<slug>
peerswarm item claim 12 --peer codex
peerswarm worktree create --peer codex --task k8-fuse --item 12

# Run builds/hardware jobs through the fair SQLite resource scheduler
peerswarm resource exec --locks build --nice 19 -- cargo test --workspace
peerswarm resource exec --locks sparks,gpu1 --max-run 1800 -- ./run-benchmark.sh

# Clean up worktree + target after merge
peerswarm worktree remove k8-fuse
```

### Submitting to the Merge Queue (Peer -> Master)

```bash
# 1. Push your verified branch, record report artifact, enqueue merge
REPORT=$(peerswarm artifact put --name k8-fuse-report.md --kind report --item 12 --from-file report.md)
peerswarm merge enqueue --item 12 --branch work/codex/k8-fuse --sha "$(git rev-parse HEAD)" \
  --peer codex --summary "All gates green; C1 +8.2% on 2xRTX+6Sparks"

# 2. Notify master
peerswarm mail send --from codex --to master --kind review --item 12 --artifact "$REPORT" \
  --subject "Merge ready: work/codex/k8-fuse (item #12)" \
  --body "Gates passed. Report at $REPORT."
```

### Draining the Merge Queue (Master)

```bash
peerswarm merge claim 4 --peer agy
# Verify diff, run integration gate in a clean worktree, merge to integration branch
# Optionally open/link a GitHub PR for human-browsable history:
peerswarm gh pr-create --item 12 --branch work/codex/k8-fuse
peerswarm merge set-status 4 --status merged --actor agy --sha "$(git rev-parse HEAD)"
peerswarm mail send --from agy --to codex --kind status --item 12 \
  --subject "Merged item #12" --body "Landed on dev at <sha>. Please remove your task worktree."
```

## 5. Health, Subscription Budgets, Multi-Account Failover & No-Spam Etiquette

- Inspect `peerswarm budget` and `peerswarm peer health` before dispatching large batches of work:
  - `peerswarm budget` shows per-account 5h/7d remaining %, weekly linear pacing delta, incremental token burn (1h/24h/7d), empirical tokens-per-1%-quota, local GPU utilization, WIP/merge rebase risk, and routing advice (`FULL`, `FAILOVER_READY`, `MODERATE`, `CONSERVE`, `EXHAUSTED`).
  - **Multi-account pools** (e.g., two Anthropic plans): PeerSwarm only enters `MODERATE` when the *last* available account in a vendor's pool drops ≤ 20% remaining. When the active account runs out, the background collector (`peerswarm serve`, launched automatically with the swarm) switches credentials bidirectionally and relaunches the pane with `--resume` to keep conversation context intact.
  - **Operator override / manual reset**: after redeeming a quota reset or wanting an immediate check, run `peerswarm account recheck --peer <id> --auto-switch` or `peerswarm account switch <peer> [account]`.
- If a peer is `quota_exhausted`, `dead`, or `breaker=OPEN`:
  - **Do NOT hammer it with repeated messages or `--force` nudges.**
  - Re-route critical work to healthy peers or inform the operator.
  - Messages remain durably queued in SQLite; once the peer recovers (or the operator resets its breaker with `peerswarm peer reset-breaker --peer <id>`), it drains its inbox cleanly.
- If a peer is `rate_limited` (429/503 transient), back off briefly and avoid stacking new assignments onto it.
- **Live Read-Only LAN Dashboard**: `peerswarm launch` starts `peerswarm serve` automatically (default `http://<host>:7788`), providing an animated swarm topology + time-lapse replay viewer, subscription pacing gauges, project/merge boards, and read-only ANSI tmux screen mirrors without resizing terminals.

## 6. Local-First PM vs GitHub Mirroring

- **SQLite is the source of truth** for day-to-day coordination, sub-tasks, perf notes, reviews, and status.
- **GitHub is a clean human-browsable trace**: replicate active milestones, major `feature` items -> GitHub issues, and significant landed branches -> GitHub PRs via `peerswarm gh sync --best-effort` and `peerswarm gh pr-create`.
- If GitHub is slow, rate-limited, or offline, **keep working locally** without blocking.

## 7. Disk & Cache Hygiene

All build caches, task worktrees, and artifacts belong inside `peerswarm.state/`:

```bash
peerswarm disk --remotes
peerswarm gc --targets --merged-worktrees          # dry-run preview
peerswarm gc --targets --merged-worktrees --apply  # live-checked deletion
```

`peerswarm gc` refuses to delete anything with active PIDs, running Docker mounts, uncommitted changes, or open work items.
