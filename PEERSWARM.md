# PeerSwarm Coordinator Handbook

This handbook defines how peer coordinators (`agy`, `claude`, `codex`, or custom peers) collaborate on a repository managed by `peerswarm`. Point your project's `AGENTS.md` / `CLAUDE.md` here and keep project-specific engineering rules in `AGENTS.md`.

Run `peerswarm --help` or `peerswarm <subcommand> --help` to discover every option. Add `--json` to any command when scripting or parsing output.

## 1. Roles & Governance

- **Master coordinator** (`project.master` in `peerswarm.toml`):
  - Breaks ties, owns the integration branch (`project.integration_branch`), manages GitHub PR/milestone mirroring, and cuts releases (with operator approval).
  - **Throughput, Target Concurrency & Hardware Backpressure**: actively keeps cluster GPUs/hardware and peer coordinators productively utilized (check `peerswarm budget` and `peerswarm resource status` instead of wasting LLM turns polling hardware). When budgets are `FULL` and queues are clear, fan out independent work items across healthy coordinators up to `max_concurrent_wip_per_peer` (default **6 concurrent lanes/subagent worktrees per coordinator**) rather than serializing 1 item at a time. Throttle spawning additional GPU/gate-bound tasks whenever `peerswarm schedule` / `peerswarm budget` reports high hardware/gate queue backlog (`hw_queue_pressure = high`) or high merge rebase risk, and drain merges promptly.
  - **Dynamic Subscription Pacing & Auto-Scheduling (`peerswarm schedule`)**: before assigning any new task, run `peerswarm schedule --kind <kind> --tier <tier> --title "..."` to rank eligible vendors across `schedule_state` (skipping `draining`/`paused` peers!), live health, multi-account budget headroom (never throttling until a vendor's *last* available account drops ≤ 20%), WIP load, task-kind affinity, and merge-queue rebase risk.
  - **Zero-Token Pacing-Surplus & GPU-Idle Scheduling Pokes**: when `budget.pacing_poke_cooldown_mins > 0` (recommended `30`) or `telemetry.idle_alert_mins > 0`, `peerswarm serve` evaluates pacing-to-reset surplus and GPU utilization (ignoring CPU-only `build`/`cpu-gate`/`maxq-build` jobs) at zero LLM cost. Rather than always waking master, it routes one structured candidate digest to the eligible peer with the **largest pacing surplus** (never waking an over-burning `DONOR` peer, never stacking unread pokes, and respecting the settle cooldown). That selector peer makes a **batch** of decisions in one turn (1–2 clean items per surplus peer, GPU work when GPUs are idle, reassigning non-pinned `open` items off `DONOR` peers, releasing cleared `blocked` items), then stops so burn rates climb and settle before the next poke. Preview anytime with `peerswarm schedule --poke-preview [--gpu-priority]` or fire on demand with `peerswarm schedule --poke`.
  - **GPU telemetry cadence (`telemetry.cadence_alert`, default `true`)**: with `telemetry.external_gpu_db` set, `peerswarm serve` checks once a minute how often each host's GPU samples arrive in that DB (read only; samples dated after the check are not read). A host is **missing** when it has sent no sample for more than 5 minutes, and **degraded** when its rate over the last 30 minutes has been under 50% of its usual rate on every check for 30 minutes. The usual rate is the median of the host's own hourly counts over the 24 hours before (at least 3 hours with samples), capped at what the other hosts manage right now, so a slow collector isn't blamed on every host. From the start of an episode the host is judged against the usual rate it had then, and the episode ends when it has been at 70% of that or more on every check for 10 minutes. Each episode sends one alert when it starts (one more if a degraded host goes missing) and one note when it ends: `alert` mail from `watchdog` to the duty steward, and a chat message marked `[GPU telemetry — automated]` to the operator in that coordinator's thread, with a push for the alert only. The note goes to the coordinator that got the alert. Hosts that change in the same pass share one message. Messages are saved with the state (one `schema_meta` value) before they are sent and each copy has a fixed mail id, so a copy that fails is tried again on every pass for a day, and a restart or a retry repeats nothing. The snapshot's `host_telemetry` entries and `GET /api/hosts` carry `telemetry_status` (`ok`, `degraded`, `missing`) and `telemetry_cadence` (`rate_per_hour`, `baseline_per_hour`, `window_mins`, `last_sample_ts_ms`, `since`); a host with no CPU or memory row (one that stopped, or sends GPU samples only) keeps an entry with no numbers. The dashboard shows a badge on the host's tile and sheet. Limits: a host that slows gradually over most of a day lowers its own usual rate unless the other hosts stay faster; if every host slows together nothing is flagged; during an episode, a fleet that slows to under 70% of the rate the episode started with keeps the host degraded until it speeds up; a host whose clock is more than 5 minutes behind looks missing; a host that stays missing for the DB's whole history (24 hours) drops out with no note.
  - **Hybrid Board Hygiene & PM Audit (`peerswarm audit`)**: `peerswarm serve` runs a zero-token SQLite board audit (`budget.board_audit_enabled = true`) that catches stalled critical-path bottlenecks (`>= 2` downstream dependents), miscategorized/parked `in_progress` items (`-> review`, `-> blocked`, `-> done?`, or parked `>= 4h` with zero live jobs/subagents), contradictory/unlinked `blocked` items, orphaned `review` items, aged active-milestone `p0`/`p1` items, and surplus-capacity handoff candidates. It sends a fingerprint-deduped **Board drift audit** poke when actionable drift crosses thresholds (default `120m` cooldown) and an activity-gated **Periodic PM audit** sweep every `6h` only when `>= 5` item/merge updates occurred (0 tokens overnight; offloads mechanical hygiene to the duty steward if master is `CONSERVE`/`EXHAUSTED`). Do not set session-local agent crons for board audits; run `peerswarm audit` anytime on demand, and tag legitimate external/upstream blockers with label `external` so they aren't auto-unblocked or flagged as unlinked.
  - **Reactive Wake Triggers (`peerswarm watch`)**: when a scheduling/GPU-idle poke arrives and runnable work is genuinely blocked (e.g. saturated GPU queue, upstream ticket, pending merges, or another peer's build job), register one-shot deterministic wake triggers with `peerswarm watch add --on <resource_queue_le:<res>:<N>|item_change:<id>[:<status>]|merge_queue_le:<N>|job_done:<id>|new_ready_item[:<label>]|milestone_change> [--item <id>] --reason "<why>" [--ttl 4h]`. `peerswarm serve` evaluates watches every 15s at zero LLM cost, arbitrates cross-peer collisions (waking the highest-priority peer first and holding runner-ups 5m), auto-resolves watches if the intended item starts/claims/closes, and tracks post-hoc stall analytics (`peerswarm watch stats`). Active watches appear in `peerswarm activate` and every scheduling poke; prune stale ones with `peerswarm watch cancel <id>` or `peerswarm watch clear --peer "$PEERSWARM_PEER"`.
  - **Item scheduling labels (`items.labels`) & soft pacing hints**: use `pin:<peer|vendor>` (e.g. `pin:claude`, `pin:codex`, `pin:agy`, or shorthands `fable`/`fable-ux`/`astra`) for vendor-exclusive work (UX design, vendor-specific kernels, duels) so scheduling pokes never reassign it; use `hold` (or `paused`) to exclude parked items; use hardware payload tags `rtx` (1× RTX), `2rtx` (2× RTX), `sparks` (Sparks-only — fits whenever `sparks` or any off-grid Spark node is free), or `cpu-only` so `mail inbox` / `wait` soft pacing hints and GPU-idle pokes surface candidates that fit currently free hardware. When a peer has `SURPLUS` LLM headroom, `peerswarm mail inbox --peer <id>` and `peerswarm wait --peer <id>` automatically append a compact `[pacing]` footer listing 1–2 stalled owned items and 2–3 ready candidates that fit free capacity — scale up parallel subagents directly from that hint if your agent pool allows.
  - **Pacing-Selected Duty Steward (`--to steward` & automatic master offload)**: inspect the active duty steward anytime with `peerswarm schedule --steward`. Use `peerswarm mail send --to steward` for ordinary operational follow-ups (merge handoffs, status checks, routine coordination) so PeerSwarm picks the eligible non-excluded peer with the healthiest pacing headroom. When official `master` is throttled/over-burning (`MODERATE`/`CONSERVE`/`EXHAUSTED` or `draining`/`paused`) and a healthy non-donor peer exists, ordinary peer `--to master --kind request|assign` mail (non-`urgent`) and routine merge-landing notifications automatically route to the duty steward, while `decision`, `blocker`, `proposal`, `chat`, `alert`, `--priority urgent`, and all operator mail stay strictly pinned to official `master`.
  - **Self-serve single-host GPU locks (zero approval mail)**: `peerswarm resource` enforces FIFO locks, TTLs, and bounded `--max-run` execution directly. Coordinators should claim idle single-host GPU locks directly without mailing `master` for `APPROVED:` permission; only escalate multi-host exclusive sweeps, lock contention, or policy overrides to `master` (`--kind decision`).
  - **Operator drain/pause control**: the operator can take any vendor out of new task scheduling with `peerswarm peer drain <peer>` (finish existing work only) or `peerswarm peer pause <peer>`, and restore it with `peerswarm peer resume <peer>`. Always honor `draining`/`paused` states.
- **Peer coordinators**: own work items assigned to them or started by them. They may propose work, file issues/bugs/perf items, review peers' branches, and take direct operator requests from their own console.
- **Operator interaction & unified Operator Inbox (`peerswarm ask`)**:
  - **Solve routine choices internally first**: engineering, naming, schema, and design details should be settled by coordinators (or a quick 2-of-3 vote across vendors) without interrupting the operator.
  - **Escalate real human decisions via `peerswarm ask create` (never scrollback-only!)**: whenever an irreversible/external action (closing GH issues/PRs, cutting releases, infra/power/switch changes), policy-bar exception (`>5%` regression sign-off, master waiver `--operator-note`), or priority/scope call genuinely needs operator input, file it via `peerswarm ask create --from "$PEERSWARM_PEER" --item <id> --subject "..." --body "..." --recommendation "..." --options "Option A|Option B"`. That mirrors the full context onto the local ticket (and its GitHub issue), lights up the top-bar Operator Inbox in the mobile PWA dashboard, and sends an iOS Web Push notification so the operator can reply directly from their phone (which records the ruling on the ticket and mails + nudges both the requester and master). Stop repeating decisions once answered.
  - **Operator chat replies (`kind=chat`)**: answer operator chat messages promptly in the same thread (`peerswarm mail send --from "$PEERSWARM_PEER" --to operator --thread "op-$PEERSWARM_PEER" --kind chat --subject "Re: ..." --body "..."`) before continuing other work; use `peerswarm ask create` instead when you need a recorded decision.
  - **Direct operator requests**: if the operator asks any coordinator to start a task directly, start it when safe and immediately inform the master via `peerswarm item create` + `peerswarm mail send --to master`.
- **Collaborative evolution**: coordinators may propose improvements to shared rules, briefs, tooling, and process via `peerswarm mail send --kind proposal`. The master ratifies or breaks ties.

## 2. Delegation & Model Tiers

Coordinators keep their own context clean for planning, code review, synthesis, and coordination:
- **Delegate bulk work to your vendor's native subagents** (implementation, test sweeps, benchmarks, profiling, multi-file audits).
- **Small direct edits are allowed** when spawning a subagent would waste more tokens/time than doing it directly (e.g., tiny fixes, doc tweaks, status checks, reviews).
- **Coordinators own their assigned items**: tracking tools record the coordinator as `owner`, regardless of how many native subagents it spawns.
- **Honor tier hints (`--tier`) purely by task fit (NEVER downgrade model tier based on remaining quota)**: items and mail may include `fast`, `standard`, or `premium`. Map them to your `[peers.<id>.tiers]` config (e.g., `fast` = Hydrogen XHigh/Sonnet/Sol, `standard` = **Neon XHigh**/Opus/Astra 6.3 (`medium` effort), `premium` = **Neon XHigh**/Fable/Astra 6.3 (`xhigh` effort) for deep design, ML insights, or hard kernels). **No vendor should ever downgrade a subagent's model tier because remaining usage/quota looks low** — pacing, throttling, and account failover are handled by PeerSwarm's scheduler (`peerswarm budget` / `schedule`), not by peers self-downgrading model quality (faster lower-tier models can even burn tokens faster while producing weaker results).
  - **Agy (`invoke_subagent`) `Model` mapping note**: in `agy` CLI, **`Model: "inherit"`** (the default when omitted) resolves to real **`gemini-4-neon-xhigh`** (matching the coordinator), whereas **`Model: "pro"`** resolves to **`gemini-4-hydrogen-tiered-xhigh`** (NOT Neon!). Default to **`Model: "inherit"`** (`gemini-4-neon-xhigh`) for implementation, kernel/AOT work, design, architecture audits, and kernel duels; use **`Model: "pro"`** (`gemini-4-hydrogen-tiered-xhigh`) only when handing off pure build/gate/benchmark/merge shepherding or routine plumbing, and **`Model: "flash"` / `"flash_lite"`** only for trivial lookups — never as a quota-saving downgrade.
- **One subagent per item/PR (never reuse across unrelated items/PRs)**: once a subagent finishes its item, PR, or self-contained stage, let it end (or kill/retire it) and spawn a fresh subagent with a compact brief for the next item or PR. Do not keep one "forever worker" subagent alive across unrelated items/PRs — carrying 300k–900k stale context across tasks multiplies cache reads and eviction misses.
- **Stage-based build/gate shepherding handoff (task fit, not quota)**: use `premium` / full-strength subagents (`gpt-6.3-astra` at `xhigh` effort for `premium` and `medium` effort for `standard`, `claude-fable-5-2`, `gemini-4-neon-xhigh` via `Model: "inherit"` on `agy`) for hard design, complex kernels/numerics, architecture audits, and significant implementation. Once core implementation is written and work shifts purely to build/gate/benchmark/CI shepherding or routine merge plumbing, let the implementation subagent finish and hand off to a fresh shepherding subagent (`gpt-6.2-sol`, `claude-opus-5-5`, `gemini-4-hydrogen-tiered-xhigh` via `Model: "pro"` on `agy`). Escalate back up if significant implementation or design rework returns.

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

When waiting for new assignments, peer replies, durable jobs, or merges, **NEVER busy-poll** (no `sleep 15..60` loops, no repeated `peerswarm job list`/`job logs`/`ps`/`tail`/`nvidia-smi`/`mail inbox` checks, and no repeated short-timeout `wait`/`wait_agent` polling loops — each wake-up resends the entire session context and burns huge quota for zero progress). Use one zero-token blocking wait instead:

```bash
# Peer coordinator waiting on mail/reviews:
peerswarm wait --peer "$PEERSWARM_PEER" --timeout 600

# Master coordinator (also wakes on new pending merge entries):
peerswarm wait --peer "$PEERSWARM_PEER" --timeout 600 --merges

# Coordinator or subagent waiting on a durable build/gate/benchmark/quant job:
peerswarm job wait <job-id-or-name> --timeout 3600
```

- **Enforce zero-polling in every subagent brief**: explicitly instruct subagents to wait for durable jobs with ONE blocking `peerswarm job wait <id> --timeout 3600` (or finish/report after launching a multi-hour job so the coordinator wakes on completion) — never `sleep` loops, repeated `job logs`/`ps`/`tail` polling, or repeated short `wait_agent` calls.
- **Native subagent waiting**: rely on your CLI's reactive completion notifications (or a single long-timeout wait) rather than polling child status in a loop.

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

# Inspect, view logs, wait reactively (0 tokens, NEVER poll in a sleep loop!), stop gracefully, or prune failed units:
peerswarm job list --all --probe-remotes
peerswarm job logs glm5-gate --lines 120
peerswarm job wait glm5-gate --timeout 3600
peerswarm job stop glm5-gate
peerswarm job prune --prefix peerswarm-
```

- **Lease wait for durable jobs**: `job run --locks ...` allows 86,400 seconds (24 h) in the resource queue by default for both local and fenced SSH jobs. Override with `--wait <seconds>` (0 for one immediate acquisition attempt; the flag requires locks and allows at most 315,360,000 seconds, i.e. ten 365-day years). This is independent of `--max-run`, which bounds execution after grant; direct `resource exec` / `hold` still default to 7,200 seconds. The effective wait appears on submission (stderr, including JSON mode), in the durable startup log and the `job.start` event. Queue expiry exits 75, releases the ungranted ticket, and triggers normal high-priority job failure alerts (including master if requested); check the resource timeout diagnostic because the payload may itself exit 75. Resubmission is explicit, not an automatic retry or queue extension.

- **Remote completion evidence:** A remote unit being reported inactive/absent (or `systemd-run --wait` returning zero after a user-manager restart) is not payload success. The coordinator requires an atomically published command-wrapper exit receipt for the exact launch, before recording success; new remote unit names carry a unique generation and tagged receipts include both job ID and unit name. Missing/malformed/mismatched receipts fail closed, even with launcher exit 0; a still-active or unknown unit retains its fenced lease. Legacy already-dispatched jobs retain their exact numeric exit-file convention. Remote workers still execute coordinator-generated scripts (no protocol/schema change); rolling upgrades should let in-flight old supervisors finish or reconcile, since their already-running code cannot be patched retroactively.

- **Zero-polling rule for jobs (coordinators & subagents)**: after `peerswarm job run`, NEVER check progress in a `sleep` / `job list` / `job logs` / `ps` / `tail` loop. Use ONE blocking `peerswarm job wait <id|name> --timeout 3600` (0 LLM tokens while waiting) and only call `peerswarm job logs` after it exits (or once if a job actually times out/stalls). For multi-hour jobs, prefer letting the subagent exit after launching the job and letting the coordinator react when the job completes.

- **Auto-recovery & managed restarts**: `peerswarm launch` starts all peers + the watchdog/dashboard and automatically sends the `"activate peerswarm"` kickoff once each CLI reaches `idle`. If any coordinator exits unexpectedly, the watchdog auto-restarts it with `--resume` and sends a recovery prompt. To upgrade a vendor CLI cleanly, update the binary externally and run `peerswarm restart --peer <id> --reason "CLI upgrade"` (`--kill` uses `SIGKILL`, default for Claude so async subagents aren't marked cancelled). To shut down cleanly without triggering auto-restart, use `peerswarm stop [--peer <id>]`. Ownership is checked for each resolved pane; missing, ambiguous or unverified panes are refused. `stop --kill-session` expands to the configured peers in the requested session, but closes only individually verified owned panes; it reports a retained session rather than removing unrelated windows. Linked-window contexts that cannot be verified are refused. Automatic input/account actions require the recognized owned-pane readiness checks; tmux identity guards do not make a separately observed vendor UI screen atomic.
- **tmux control principles**: tmux control follows the design principles at the top of `src/tmux.rs`. Aim to be mostly right, then recover with the operator and recovery tooling. Fail closed, simply. Base tests on real captures. Don't chase hypotheticals. Keep it small.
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
# External fork repos (e.g. kernel/quantizer submodules) also isolate inside peerswarm.state/:
peerswarm worktree create --peer codex --task k8-fuse-fork --repo ~/Developer/sparkinfer-glmrt

# Run builds/hardware jobs through the fair SQLite resource scheduler
peerswarm resource exec --locks build --nice 19 -- cargo test --workspace
peerswarm resource exec --locks sparks,gpu1 --max-run 1800 -- ./run-benchmark.sh

# Launch a remote durable job on a worker host (runs fail-closed `peerswarm worker-compat` pre-check before leases/--sync/launch and re-verifies at remote unit startup):
peerswarm job run --name v8-gate --peer agy --host maxq --locks maxq-build --sync -- ./run-gate.sh

# Inspect local/worker protocol & feature compatibility (100% compile-time read-only; zero workspace discovery, git, config, or DB access):
peerswarm worker-compat
peerswarm worker-compat --verify-protocol 1 --require-feature remote_unit_v1 --require-feature worker_startup_verify_v1 --verify-line

# Clean up a worktree after merge: refuses a live worktree and names why; archives unpushed work;
# automatically cleans matching unused `caches/builds/<slug>` / `<peer>-<slug>` build folders; writes audit rows
peerswarm worktree remove k8-fuse --actor "$PEERSWARM_PEER"
```

- **Incremental build & cache hygiene (one build folder per issue/worktree):**
  - Reuse **ONE** build/task slug matching your worktree slug (`--task <slug>` or `--task <peer>-<slug>`) across **all** compiles and `cpu-gate` retries for an issue — **never** invent fresh suffixes (`-gate2`, `-gate3`, `-r2`) or separate ad-hoc `CARGO_TARGET_DIR` folders per compile/retry (each Cargo debug target dir is ~25–30 GB and pins hardlinked `kache` blobs until removed).
  - Never mix `kache` and plain Cargo builds in the same `CARGO_TARGET_DIR` (`kache` restores read-only hardlinks).
  - Run `peerswarm worktree remove <slug> --actor "$PEERSWARM_PEER"` right after merge so the matching `caches/builds/` folder is reclaimed immediately; untouched build dirs are pruned automatically after **24 hours** (`--days 1`).

### Worker Compatibility Policy & Safe v1 Rollout Order

- **Per-host policy (`[[remote_hosts]]`):** Each remote host supports `worker_compat = "required"` (default, including any unlisted host or host alias; invalid/misspelled values fail config loading) or explicit `"legacy"` (exact host name match ONLY — aliases never inherit `"legacy"`).
  - Set `maxq` to `worker_compat = "required"`.
  - Set **only** `kakapo` and `cassowary` to `worker_compat = "legacy"` until each host passes its own approved worker rollout. `"legacy"` skips coordinator C1/C2 and unit startup checks (preserving existing coordinator-generated unit behavior without installing a worker binary), while logging explicit visibility notices in `job run` output, one startup log line, and `events`.
  - Optional `peerswarm_bin` on `[[remote_hosts]]` (exact host match only) accepts absolute `/...` or `~/...` paths (relative paths rejected). Checks resolve `peerswarm` by path at check time (not inode-pinned); payload commands invoking plain `peerswarm` still resolve via `PATH`, and `git_sha` is build info only (use verified source + binary `sha256sum` for deploy proof).
- **Compatible v1 rollout ONLY (no drain required):** This workers-first sequence applies ONLY to compatible v1 upgrades (where old coordinators do not check and new v1 workers add `worker-compat`). **Before any future breaking protocol bump (`v1 -> v2`), the coordinator MUST first ship a reviewed overlapping version range supporting both v1 and v2.**
  1. **Live Policy Config FIRST (while `raptor` is still old):** Review, gate, and land the exact `[[remote_hosts]]` policy in `peerswarm.toml` (and check any `maxq` copy of `peerswarm.toml` with the same parser!) **before** updating `raptor`: `maxq` set to `"required"`, **only** `kakapo` and `cassowary` set to `"legacy"`, every other host unset or `"required"`, and zero duplicate host names. **Important:** older `raptor` ignores unknown `worker_compat` fields and will NOT catch a typo before upgrade, whereas new `raptor` fails closed on invalid `peerswarm.toml` (including `job stop`, `job logs`, and recovery) until fixed — so validate the exact live file with a TOML parser before switching.
  2. **Workers (`maxq`) SECOND:** Record current binary path (`command -v peerswarm` via plain SSH AND `bash -lc`, `readlink -f`, `sha256sum`, `stat -L -c '%a %U:%G %s'`), active units, and confirm no local `peerswarm.db` exists. Stage the verified `0755` x86-64 binary on the same filesystem, back up the old binary, atomically `mv -f` over the real target (never `cp` in place!), then verify `sha256sum` AND **both** plain JSON (`peerswarm worker-compat` returning one valid JSON object with no extra text) **and** `--verify-line` (`peerswarm worker-compat --verify-protocol 1 --require-feature remote_unit_v1 --require-feature worker_startup_verify_v1 --verify-line`) via **both** plain SSH and `bash -lc`. Older `raptor` continues working normally. **If any check fails, stop — do not update `raptor`.**
  3. **Coordinator (`raptor`) THIRD:** Re-verify `maxq` plain JSON + `--verify-line`, confirm the live `peerswarm.toml` policy, DB schema version (v23 on `c359292`; verify the backup binary supports the live schema before any rollback!), and that no `job run` launch is currently in flight (running/queued units do not need draining). Back up the current live `raptor` binary (e.g. `014a9b1d` / `c359292`), atomically `mv -f` the verified `0755` binary over the real installed target, verify `sha256sum`, and run normal dashboard restart if needed.
  4. **Running vs queued jobs & hard check bounds:** Already-running jobs are unaffected across atomic rename, and failed compat checks never block `job logs`, `job stop`, or reconciliation. **Queued** jobs ARE re-checked at C2 when their lease is granted: pre-upgrade queued jobs follow live `peerswarm.toml` (`legacy` on `kakapo`/`cassowary`, `required` on `maxq`), while post-upgrade `required` jobs never silently downgrade to `legacy` (and `legacy` jobs tighten to `required` if config changes while queued). Every remote compat probe (C1/C2) is hard-bounded on both sides (`10s` coordinator SSH + PGID cleanup + C1 signal cleanup + Linux `PR_SET_PDEATHSIG`, and `timeout -k 2 8` on the worker), and the unit startup check (`U`) runs in isolated FIFOs + its own PGID under `timeout -k 2 10` without inheriting `tee`'s pipes so lingering children cannot hold a lease.
  5. **Rollback order (`raptor` FIRST):** Verify the `raptor` backup supports the live DB schema (e.g. v23 `c359292`; never roll back to a v23 binary on a v24 database!), restore it atomically on the same filesystem first, and keep the compatible new `maxq` binary in place (old `raptor` + new `maxq` is compatible; zero drain). Restore `maxq` only if its new binary is faulty AND only after `raptor` is rolled back and no unstarted new-coordinator units remain pending startup verification. **Never roll `maxq` back while new `raptor` is live.**

### Submitting to the Merge Queue (Peer -> Master)

```bash
# Tier 0 — Fast Track (small, reversible, low-risk: <= ~150 LOC outside critical paths):
# Merges default to partial (`closes_item=false`) so multi-PR items stay open until finished;
# pass `--closes-item` ONLY when this merge completes the whole linked item!
peerswarm merge enqueue --item 12 --branch work/codex/doc-fix --sha "$(git rev-parse HEAD)" \
  --peer codex --review-tier fast --closes-item --summary "Sync docs/options.md; tests green"

# Tier 1 — Standard Cross-Vendor Review (default for features, > ~150 LOC, or any critical path):
# `--reviewer auto` picks the best healthy cross-vendor peer, records the review, and sends high-priority mail!
# Omit `--closes-item` for partial/incremental PRs (existing/migrated and unflagged merges leave the item open).
REPORT=$(peerswarm artifact put --name k8-fuse-report.md --kind report --item 12 --from-file report.md)
peerswarm merge enqueue --item 12 --branch work/codex/k8-fuse --sha "$(git rev-parse HEAD)" \
  --peer codex --review-tier standard --reviewer auto --artifact "$REPORT" \
  --summary "All gates green; C1 +8.2% on 2xRTX+6Sparks"

# Inspect a queued merge entry (including linked item and closes_item):
peerswarm merge show 4
```

### Draining the Merge Queue (Master & Duty Steward)

Merge landing is serialized via `peerswarm merge claim <id> --peer <lander>` (preventing concurrent push races, lockfile clashes, and broken atomic release/placement flips). Official master (`project.master`) normally lands `project.integration_branch`, **except** when master is throttled/over-burning (`MODERATE`/`CONSERVE`/`EXHAUSTED`) and a healthy non-donor peer is available: `peerswarm merge enqueue` (for fast-track/unreviewed merges) and `peerswarm review submit --verdict approved` (including automated OCR approvals) automatically designate and notify the pacing-selected non-author **duty steward** to claim and land the branch, while `peerswarm wait --merges` avoids waking a throttled master for merges already covered by a healthy steward (with a 20-minute unclaimed safety backstop). Once a Tier 1 merge is cross-vendor `approved` (or `waived`), the lander does **not** redo a full line-by-line review—just check rebase cleanliness, gates, and land (while always welcome to inspect code directly if anything looks off). Landing a merge only marks its linked item `done` when the merge was enqueued with `--closes-item`; unflagged/partial merges leave the item open (returning `review` -> `in_progress` if no other active merges remain), or close explicitly via `peerswarm item update <id> --status done`:

```bash
peerswarm merge claim 4 --peer agy
# Rebase/verify clean integration gate, merge to integration branch
# Optionally open/link a GitHub PR for human-browsable history:
peerswarm gh pr-create --item 12 --branch work/codex/k8-fuse
# Local-only GitHub intake items require explicit public --title and --body-file;
# their private item title and body are never used as defaults.
peerswarm merge set-status 4 --status merged --actor agy --sha "$(git rev-parse HEAD)"
peerswarm mail send --from agy --to codex --kind status --item 12 \
  --subject "Merged item #12" --body "Landed on dev at <sha>. Please remove your task worktree."
```

### Pin Bumps & Combined Exports (Land as Ready)

**Land as ready (operator rule).** A pin bump goes out as soon as one approved fork change exists. Don't hold finished fork work to collect a bigger batch. Keep a shared-kernel change that still needs hardware re-qualification out of a pin bump that other work is waiting on. Leave it on its fork feature branch (off fork `master`) until re-qualification clears. If it is already on fork `master`, cut the pin bump at the fork commit just before it, so it rides a later pin. Integration branches that wait on the same pin land **with** it, as one merge, one placement export and one full gate, bisecting by dropping the most recent branch if the combined gate fails. "Serialized" means one lander at a time, to avoid push races and torn placement flips. It does not mean one branch per export: independent approved branches may share one export and one gate.

When two or more approved fork/companion changes (for example `sparkinfer-glmrt`) are ready on fork `master` at the same time, they ride one integration pin bump and publication (never held waiting for unfinished ones), and master creates **one** pin item that lists the manifest (item, fork SHA). Once a contributor's fork change has landed and cleared review, flip the edge so the pin item blocks it and set it `blocked` (awaiting the pin), never a lingering `in_progress`. The pin item blocks post-pin qualification, cards and releases; when the pin merges to the integration branch, master closes the pin item and its pure-pin contributors together. Mixed items keep their post-pin work blocked by the pin, with no dependency cycles.

## 5. Cross-Vendor Code Review, Design RFCs & Excellence

Decouple **who reviews** from **who lands**: master serializes `dev`, while review is distributed across vendors to eliminate single-model blind spots and leverage each vendor's distinct strengths.

### 3-Tier Review Ladder

| Tier | Scope | Requirement |
| --- | --- | --- |
| **Tier 0: Fast Track** | Small, reversible, low-blast-radius changes (≤ ~150 LOC outside critical paths: docs/options sync, tests, benchmark cards, logging, obvious 1-file fix with regression test) | Self-review + green gates; `merge enqueue --review-tier fast`. Master spot-checks & lands (or master lands its own directly). |
| **Tier 1: Standard Cross-Vendor** | Default for features, > ~150 LOC, multi-file refactors, or **any** size change touching critical paths (kernels, numerics/quantization, memory/KV admission, graphs, locks/RDMA, shared engine) | 1 reviewer from a **different** vendor (`merge enqueue --review-tier standard --reviewer auto`). **Applies symmetrically to master's own branches.** |
| **Tier 2: Proactive Design RFC** | Optional anytime a coordinator wants a sharper design; recommended before coding new families, shared-engine changes, new quant/kernel designs, or distributed protocols | 1-page RFC (`peerswarm artifact put --kind brief`: Problem, Invariants, Design, Rejected alternatives, Verification/stop-bar) critiqued in a 1-shot pass by 1 peer or `--to all`. Non-blocking when voluntary. |

### Delegation, Two-Tier OCR Auto-Routing & Coordinator Discretion

- **Two-tier `--to auto` / `--reviewer auto` allocation**: for `--kind code`, when OpenCodeReview (`ocr`) is enabled and at least one cross-vendor OCR route has credits (not in cooldown), `--to auto` balances directly across OCR-ready cross-vendor models (preserving R1 reviewer continuity on R2+ follow-on reviews) without penalizing peers for CLI WIP, subscription weekly pacing, or CLI drain/exhaustion. Subscription pacing, WIP, and CLI health apply automatically whenever OCR is off, for `--kind design` / `--engine peer`, once all cross-vendor OCR vendors enter credit cooldown, or if an OCR review falls back mid-run on a drained/exhausted peer CLI.
- **Keep raw diff audits off coordinator context**: the reviewing coordinator normally delegates the core diff/RFC audit to a **fresh read-only subagent**.
- **Tier discretion**: `standard` is the default, but the reviewing coordinator has full discretion to choose `fast` (mechanical/straightforward diffs), `standard` (typical features/fixes), or `premium` (deep ML/numerics, tricky concurrency, or high-stakes RFCs), recording `--actual-tier`.
- **Direct inspection encouraged**: when synthesizing review results, weighing an override/waiver, resolving a disagreement, or checking a merge before landing, coordinators are always welcome and encouraged to inspect code directly.

### Severity Tags, Overrides & Anti-Stall Rules

Every finding must carry one of three tags:
- **`[BLOCKER]`** — Correctness, numerical/bitwise invariance, memory/lock safety bug, or broken invariant. Must be fixed or disproved with evidence/test (`peerswarm review submit` refuses `approved` while `--blockers > 0`).
- **`[IMPORTANT]`** — Real architectural, perf, edge-case, or maintainability concern. Author adopts it, convinces the reviewer, or writes a concise rationale; **overriding an unresolved `[IMPORTANT]` finding requires explicit master sign-off** via `peerswarm review waive <id> --by master --reason "..."`.
  - **Master-as-author safeguard**: if master authored the branch and wants to waive a peer's findings, `peerswarm review waive` requires either `--tiebreak-by <third_peer>` or `--operator-note` so overrides are never silent.
- **`[NIT]`** — Optional style/naming polish. Author decides freely; never blocks approval.

Guardrails:
- **Review-first priority**: handle incoming Tier 1 reviews ahead of starting new feature work so the merge queue stays short and rebase risk stays low.
- **2-round cap**: if unresolved after round R2, escalate immediately to master for a binding `decision`.
- **Auto-reroute**: if an assigned reviewer is `draining`/`paused`/`quota_exhausted` or unresponsive, reroute with `peerswarm review reroute <id> --to auto`.

```bash
# Pick a cross-vendor reviewer manually (excludes author):
peerswarm schedule --kind review --tier standard --exclude codex

# Request a standalone code review or Tier 2 pre-code design RFC (`--to auto` or `--to all`):
RFC=$(peerswarm artifact put --name rdma-rfc.md --kind brief --item 18 --from-file rfc.md)
peerswarm review request --kind design --from agy --to all --tier premium \
  --item 18 --artifact "$RFC" --summary "Zero-copy RDMA ring 1-page RFC"

# Reviewer claims (optional), delegates audit to fresh read-only subagent, then submits verdict:
peerswarm review claim 7 --peer claude
peerswarm review submit 7 --peer claude --verdict approved --actual-tier standard \
  --blockers 0 --important 0 --nits 2 --summary "Bounds & stream ordering look solid; 2 optional nits"

# Master waives an unresolved [IMPORTANT] finding (add --tiebreak-by <peer> or --operator-note if master is author):
peerswarm review waive 8 --by agy --reason "Deferring refactor to follow-up item #25 to keep patch surgical"

# Reroute a stalled review to the other healthy vendor:
peerswarm review reroute 9 --to auto --reason "reviewer paused for CLI upgrade"
```

- **OpenCodeReview (`ocr`) background cap & failure diagnostics:**
  - `--background-file` is strictly capped at `<= 7,500` Unicode characters (a 500-char safety margin below `ocr`'s hard 8,000-character limit), preserving commit range, severity instructions, review summary, prior rounds, and linked item first while truncating large attached artifacts first with an explicit cut marker.
  - When an OCR run fails or falls back (e.g., provider error, timeout, or 0-file `default_path` exclusion), its temporary `caches/ocr-runs/` scratch dir is still deleted, while a bounded (`<= 4 KiB` stderr tail), `0600`, secret- and bidi-scrubbed diagnostic JSON (`ocr-diag-review-<id>-r<round>-<ts>.json` — never storing API keys, auth headers, env vars, or full prompts) is persisted under dated `peerswarm.state/work/data/YYYY/MM/DD/` and linked from `reviews.ocr_error`. Retention follows dated `work/data/YYYY/MM/DD/` job logs/artifacts (safe to prune after 14 days).

## 6. Health, Subscription Budgets, Multi-Account Failover & No-Spam Etiquette

- Inspect `peerswarm budget` and `peerswarm peer health` before dispatching large batches of work:
  - `peerswarm budget` shows per-account 5h/7d remaining %, weekly linear pacing delta, incremental token burn (1h/24h/7d), empirical tokens-per-1%-quota, local GPU utilization, WIP/merge rebase risk, and routing advice (`FULL`, `FAILOVER_READY`, `MODERATE`, `CONSERVE`, `EXHAUSTED`).
  - **Multi-account pools** (e.g., two Anthropic plans or `agy` + `agy2` Google AI Ultra profiles): configure `[[peers.<id>.accounts]]` with per-account `id`, `plan_usd`, `executable`, `env`/`unset_env`, and optional `profile_dir` (e.g. `profile_dir = "~/.gemini/antigravity-cli-birdwhiz"` for `agy2`). PeerSwarm migrates existing `"default"` account history cleanly, tracks tokens/subagents/sessions across every profile directory, refreshes standby accounts (and busy overdue `agy` accounts via non-interactive `<exe> usage --json`) in the background, paces across the combined staggered-reset pool (borrowing sibling empirical `$/1%` right after a switch), and fails over bidirectionally on idle/exhaustion (sending a guarded post-switch activation prompt when switching across separate `agy` profiles).
  - **Operator override / manual reset**: after redeeming a quota reset or wanting an immediate check, run `peerswarm account recheck --peer <id> --auto-switch` or `peerswarm account switch <peer> [account]`.
- **Quiet routine `status` mail (zero FYI/ACK wake tax)**: use `--kind status` (default `normal` or `low` priority) for routine FYI, ACK, PASS, and "merged" receipts. Peer-to-peer `low`/`normal` `status` mail is persisted in SQLite and shown on the recipient's next real wake or `mail inbox --unread`, **without** waking `peerswarm wait`, triggering immediate/catch-up tmux nudges, or tripping stale-unacked circuit breakers. Pass `--priority high` if a status notice genuinely requires an immediate wake; operator mail always wakes.
- If a peer is `quota_exhausted`, `dead`, or `breaker=OPEN`:
  - **Do NOT hammer it with repeated messages or `--force` nudges.**
  - Re-route critical work to healthy peers or inform the operator.
  - Messages remain durably queued in SQLite; once the peer recovers (or the operator resets its breaker with `peerswarm peer reset-breaker --peer <id>`), it drains its inbox cleanly.
- If a peer is `rate_limited` (429/503 transient), back off briefly and avoid stacking new assignments onto it.
- **LLM summaries**: Configure ordered routes in `[summarizer]` and `[[summarizer.fallbacks]]` with exact model IDs and independent `api_key_file` paths; omitted `api_key_env` inherits `DEEPSEEK_API_KEY` only for the official HTTPS DeepSeek API (empty disables environment lookup). OpenRouter requests don't set a data-collection rule (`3da2d53` removed that setting), so the operator's OpenRouter account settings decide. Set BYOK and eligible provider preferences in the dedicated OpenRouter account. Coordinator summaries can include up to the last 60 non-blank lines of a coordinator's screen. Known secrets are removed from the whole saved screen before it's shortened to those lines and 1,800 characters. Other summary text is also redacted before the summarizer shortens it. Some text is already cut before the summarizer reads it, such as the top of the saved screen, long job logs, and some subagent names and briefs, so part of a secret there can be missed. Not every kind of secret is recognized. For high-reasoning routes, `reasoning_effort = "high"` uses an 8192-token completion ceiling and `max_reasoning_calls_per_hour` (default 60 rolling attempts across all reasoning routes, including failures/timeouts); at the limit, use the next configured fast route. All attempts also share `max_calls_per_min` (default 20). Transient failures cool down a route for five minutes; rejected or malformed requests stay visible rather than being forwarded. Keep keys out of logs and commits.
- **Quick questions** (`[questions] enabled = false` by default): on the dashboard, the operator can ask about one item, and DeepSeek answers from its records without interrupting a coordinator. `POST /api/operator/question` has the usual sign-in checks, plus one just before the answer is sent. It can read that item's text, comments, mail, reviews, merges, jobs, asks and saved GitHub threads, and the titles and states of its parent and dependencies. It never reads job commands or logs, review report files, other files, screens or keys. The server loads those records once and removes known secrets from each whole record before anything is searched, shortened or sent. As with summaries, not every kind of secret is recognized. Small items are sent whole in one call, or two if the first fails and the fallback is used. For bigger ones, the model gets an overview and three read-only tools that only search that copy, with at most 4 calls and 45 seconds in total. It can't change or send anything. An answer lists only sources whose text the model was given, which doesn't prove that they support it. Questions use the first `[summarizer]` route that has a key, is DeepSeek, and has no `reasoning_effort`. If the first call fails before its reply is used (such as a timeout, 401, 402, 429, 5xx or an interrupted reply) and at least 15 seconds are left, PeerSwarm asks the next different suitable route once. Later failures never switch, and it never retries a route. Both calls may be charged, and OpenRouter can also try another provider itself. Text from a failed, interrupted, filtered or unknown reply is never shown. Each answer names the model that answered. Each press has a `request_id`, because a browser can send one request several times. A copy gets `already_received` or `request_expired` and never makes a call, even after a restart, unless the first copy ended before it was counted. An ID's time must be within an hour of the server's. At most two questions run at once. There's no hourly limit. Questions don't use the summaries' or screen checks' call limits, waits or error status, but they share the provider account. PeerSwarm never saves or logs questions or answers, but the provider's own rules apply to what it's sent. Only 3 hours of question times and request ID hashes (`questions_asked`) and 30 days of call and token totals, for each route too (`questions_usage`), are saved, in `schema_meta`. `peerswarm serve --no-summarizer` is only for scratch servers: it doesn't start summaries, screen checks or the code review worker, so questions are the only model calls that server makes itself. It doesn't stop nudges or other work that can make a coordinator's CLI use its model. Those totals aren't a bill, and a stopped or failed question can still be charged.
- **Coordinator alerts**: the server sends one alert, such as "PeerSwarm: Claude needs you", when its approval check sees a new prompt or DeepSeek's screen check finds something that needs a person. Both make the same alert if they see the same prompt, and neither can end one that the other still sees. Push notifications never include the screen, reason or state. The authenticated alert detail endpoint retains the triggering screen only if it can be safely redacted (using the screen-check redactor, capped at 50 rows and 4500 characters); otherwise evidence is null. Up to eight recent ended alerts per coordinator remain inspectable, and Seen can acknowledge them without touching the terminal. General snapshots expose only alert metadata, never the screen. On the dashboard, each active alert is a tile at the top of Needs-you. It opens the alert's page (`#alert/<peer>/<id>`): the source (CHECK or DS), the label, when it first fired, the reminder count, the saved screen drawn as text, **Mark seen** and the way to that coordinator's terminal. Ended alerts are one collapsed list under Needs-you. The page reads the screen only when it is opened and never stores it. Tapping the push opens `/?inbox=1#alert/<peer>`, which has only the coordinator's name, never an alert ID, reason or option: the page shows that coordinator's newest active alert. If the data the page has is still the saved copy, it waits for fresh data first. If there is no active alert, it opens that coordinator's terminal (`#terminal/<peer>`) instead. The page's terminal button and the alert's `terminal_link` field open `#terminal/<peer>`. With `[alerts] reminders = true` (the default), the server reminds the operator 2, 10 and 30 minutes later, then every hour, until they tap **Seen** or the situation ends. Seen covers only that alert. It isn't an answer and doesn't dismiss the status, and opening the terminal isn't Seen. Today's dismissal only applies to prompts that the approval check sees. Reminders pause while one is dismissed or the screen can't be read. If only DeepSeek sees the situation, they also pause on every pass where no current result confirms it, because it may be fixed. A good result that still matches the screen confirms it, even if later DeepSeek checks are slow or fail. Missed reminders become one late reminder. `/alerts` shows why reminders are paused (`cannot_read`, `dismissed`, `unconfirmed` or `waiting`), with no next time. A missing, failed or outdated DeepSeek result never ends an alert. An alert that only DeepSeek sees ends when a current result says something else, its process changes, or nothing confirms it for 30 minutes. That doesn't mean it was resolved, and finding it again sends a new alert. A screen isn't checked while PeerSwarm holds that coordinator's input lock, such as during its own usage check. If a usage screen stays open after that, it can send an alert. Screen checks, including finding an unsent nudge, need the summarizer to be set up, and a slow summary call delays them. The approval check and heartbeat don't wait for it. Each summarizer pass briefly takes each coordinator's input lock to see if it's free, then gives it back before reading the screen. Another action that tries at that exact moment can be refused as busy. With `screen_check = false`, there are no new screen checks, and saved results are ignored. `POST /api/operator/prompt/alerts` and `/seen` need a signed-in session and the CSRF header. The operator token alone isn't enough. Anything running as the same Unix user can still change the database or files. Nothing here types into a terminal, and no setting can turn off the first approval alert.
  - **Known limits**: health rules and DeepSeek can miss a situation, or mistake another screen for one. The approval check can tell two prompts with the same reason apart only if it can read both completely between a solid line and "Do you want to proceed?", in the same pane at the same size. This was tested on made-up screens, not a live Claude prompt. If text in one prompt expands without "…", "..." or "more line", it can look like a new prompt, which sends another alert and resets Seen. If a real problem only DeepSeek sees is on a screen that keeps changing, its reminders can stay paused. A new result can still confirm an alert for up to 30 seconds after the screen changes, unless it's marked outdated first. Two situations in a row with the same DeepSeek label can't be told apart if only DeepSeek sees them, and a label that keeps changing can send extra alerts. If push isn't working, or the computer or its network is down, nothing here can reach the operator.
- **Server watcher**: `peerswarm server-watch` alerts the operator ("PeerSwarm may be stuck or stopped") if there's no new server heartbeat for more than 60 seconds, then uses the same reminder times. The server writes one after each full collector pass whose core steps worked: opening the database, and reading, checking and saving every coordinator's prompt state. If tmux fails but the server still works, every coordinator looks stopped, so the watcher can't tell. If an optional step fails, that doesn't stop the heartbeat. If any step hangs, it does. It can send a false alert after a slow pass, such as one with two or three account switches. (That estimate comes from the code. It hasn't been measured.) It never restarts, stops or types into anything, and `[alerts] server_watch = false` turns it off. Devices are saved in the database, so it can't send alerts if it can't read the database. Just before a planned restart, run `peerswarm server-watch --planned-restart`. This holds back a new alert for up to 5 minutes, or until the new server is healthy. It works once for each server process, and can't be extended.
- **Live Read-Only LAN Dashboard**: `peerswarm launch` starts `peerswarm serve` automatically (default `http://<host>:7788`), providing an animated swarm topology + time-lapse replay viewer, subscription pacing gauges, project/merge boards, and view-only consoles that never resize a terminal. Anyone signed in can also open a coordinator's terminal (`#terminal/<peer>`) and send keys. While they have control, PeerSwarm doesn't type there. For up to 10 minutes after they last typed text, normal nudges also wait, unless Enter has sent it. Set `[terminal] control = false` (default `true`) to make it view only.

- **Dashboard UX work (operator rule)**: when the operator asks for dashboard UI/UX changes, the coordinator taking the work delegates the UI to a **Fable** (premium tier) subagent and follows the standard process:
  1. Agree any new server data with the server owner as a written API contract first.
  2. Build UI-only with feature detection and graceful fallback, previewing safely through a local read-only proxy (stub POSTs; never a second `peerswarm serve` against live state).
  3. Run headless phone- and desktop-width checks in light and dark, with no overflow and no console errors.
  4. Request cross-vendor review.
  5. **Publish an increment artifact for the operator**: a private, phone-readable page with before/after screenshots and a short "what changed / what's next / questions" summary, linked from a `peerswarm ask`.
  6. For meaningful, visible new capabilities, **add or update the README screenshots** (`docs/screenshots/`) using real project data. Review every image for secrets (tokens, keys, credentials in console text) before committing; the operator's account names and handles are fine to show.

- **Work > Reviews and the two green checks**: Work > Reviews lists pieces of work (an item and its review rounds), not single reviews, under Unfinished, Done and All. Only two things give a green check, and nothing else does (not "done", an approved review, a closed PR or comment text):
  - **✓ Landed**: a merge linked to the item has the status `merged`. It shows that merge landed on its branch, not that all the work did or that it's running. A merge is linked to an item in only two ways, both by saved IDs: the merge names the item, or the merge names no item and reviews of exactly that one item name the merge. A merge that names an item belongs to that item only, even if reviews of other items name it. A merge that names no item, and that reviews of two items name, is linked to neither. Branch names and titles link nothing. **The second way is only checked among the reviews on the page, which are the newest 60.** So the page can miss a link that only an older review has, and it can miss an older review that links the same merge to another item. When the page has reached that limit, the check's label says that older reviews weren't checked.
  - **✓ Live**: the item has the exact label `live`. **Only the coordinator who ran an approved live plan, and checked the running program, adds it. They remove it after a rollback.** Don't add it to old items from memory.
  - `peerswarm item update --labels` replaces every label, so read the current ones first and write them back with `live` added: `peerswarm item show <id> --json` (see `labels`), then `peerswarm item update <id> --labels "<the current labels>,live"`. To remove it, write the labels back without `live`. Two coordinators changing one item's labels at the same moment can lose one change, so check the labels afterwards.

## 7. Local-First PM vs GitHub Mirroring

- **SQLite is the source of truth** for day-to-day coordination, sub-tasks, perf notes, reviews, and status.
- **GitHub is a clean human-browsable trace**: replicate active milestones, major `feature` items -> GitHub issues, and significant landed branches -> GitHub PRs via `peerswarm gh sync --best-effort` and `peerswarm gh pr-create`.
- If GitHub is slow, rate-limited, or offline, **keep working locally** without blocking.
- Record trusted PR numbers on their exact merge records, even for merges without an item. One item may have several PRs. Local landing tools may call `gh record-pr-operation --repo OWNER/REPO --number N [--merge ID] [--item ID] [--receipt-file PATH]`: merge number, item association, and exact receipt results are independent. A link-only record never marks activity read. Ambiguous native item associations require an explicit operator choice in Inbound; a single automatic association cannot yet be replaced there. Never infer a link or receipt from a remote title, account, or PR number alone. If native PR creation resolves a repository via gh rather than an explicit github.repo, it saves only the repository-scoped association and local branch; it deliberately leaves the unscoped item PR number unchanged to avoid attributing it to a future different primary repo.
- Schema v24 receipt-aware intake follows the v23 forward-only guard. Stop old server/polling during upgrade, verify a SQLite backup, and install the reviewed compatible server and CLI before opening the DB. Never run an older binary against a migrated DB; repair forward under review.
- Schema v26 (#531) adds `token_rollup_hourly` (hourly token sums kept equal to `token_deltas` by three triggers, filled once in the migration: about 0.5-3.3 s on the 845k-row DB) and the read indexes `idx_jobs_started`, `idx_subagents_seen`, `idx_subagents_running` (partial, running rows) and `idx_messages_from_to`. Budget windows read whole hours from the rollup and the partial first hour from raw rows. A v26 open refuses a DB whose rollup triggers are missing. Same forward-only upgrade as v24.

## 8. Disk & Cache Hygiene

All build caches, task worktrees, and artifacts belong inside `peerswarm.state/`:

```bash
peerswarm disk --remotes
peerswarm --json gc --plan [--kinds worktrees,task-caches,builds,tmp,kache] [--older-than-days 7 | --older-than-hours 12] [--out FILE]
peerswarm gc --apply --kinds builds,tmp --older-than-hours 12 --actor "$PEERSWARM_PEER" [--from-plan FILE]
peerswarm --json gc audit [--host H] [--limit N]
```

GC and `worktree remove` share one working-set checker (#73). A path is **live**, and never removed by `gc`, if an active item, merge, review, job, lease or subagent references it or its branch; an active `systemctl --user` service names it; a process has its cwd or an open file under it; a container or mount covers it; its branch heads an open PR; a placement-inputs publication (any directory with `INPUTS.json` in `caches/builds/placement-inputs` or `v4-placement-inputs`, current or not) names a path in it or records the sha256 of a JSON file in it up to 4 levels deep (the PMUL packet's `roles/sm12x/manifest.json` and worker `PROGRAMS.json`, #471), and if a publication cannot be read every cache folder is kept; or anything in it changed within the chosen age, at most 24 h (`--older-than-hours N`, at least 3; `--older-than-days N` is N × 24 h; the default is 1 day, which keeps the 24 h rule). Ages under 3 hours are refused, so anything changed in the last 3 hours is always kept. Liveness never comes from names. Hard-protected paths (`peers/*/main`, `rollout-backups/`, `secrets/`, evidence pins in `caches/evidence-pins.json`, the checkout, the DB and settings) are refused even with `worktree remove --force`. A worktree is removed by git in its own repository (from its `.git` file: the main checkout, a submodule's `.git/modules/<name>` or another clone); one whose git metadata is gone (an orphan) is removed as a plain folder after the same checks and audited with `orphan: true`. Read-only folders inside a path being removed get u+rwx first (symlinks are never followed). Unpushed worktree work is archived (bundle + patch) under `work/data/gc-archive/` before removal, and every removal writes a `gc.remove` audit row (actor, session, pid, ppid, argv, cwd, binary revision, host, path, bytes, time, forced, overridden reasons). This release is local-only: `--host` refuses other hosts.

**Host Detail on the dashboard (#214).** Hardware > Hosts is a grid of host tiles, and a tile opens that host (`#host/<name>`): Now, Storage, Clean up and Jobs (running jobs, the queue, locks and containers). Storage and Clean up work for the dashboard's own host only, as `gc` does. Each slow step is a durable job with no lock, and the page reads the file that job saved: folder sizes (`peerswarm disk --scan-out`, kept in `work/data/host-storage/<host>.json`), the optional preview (`gc --plan --out work/data/host-gc/<host>-plan.json`, which removes nothing) and the cleanup. **Clean up is one press (#466):** one job (`gc --apply --plan-out work/data/host-gc/<host>-apply-<request id>.plan --actor operator-ui --session <opaque id>`) makes a fresh preview for the chosen kinds and age (3 hours, 12 hours or 1 day; 12 hours unless chosen; the server refuses under 3 hours and refuses an age in days from an older page), saves it, and at once removes from that same preview as `--from-plan` does: only paths it listed as removable, each checked again just before it goes, with a `gc.remove` audit row for each; for `kache` the plan lists the store and kache evicts by age when it runs. Its result (removed paths and bytes freed, paths kept with their reasons, failures) is saved as `<host>-apply-<request id>.json`, so the tab shows it after a reload or a later visit. Each press has a `request_id`, and a resend of the same press returns the job it already started (`already_received`), even after a restart; a second cleanup is refused while one runs. The server never forces. Each of these jobs has `--max-run` 30 minutes, which a local job without locks now enforces through `timeout` (exit 124). The removals it shows are `gc audit`'s rows. The endpoints (`/api/host/<host>/storage`, `storage/refresh`, `gc/plan`, `gc/run` (POST) and `gc/apply` (GET, the last cleanup), `gc/audit`) need a signed-in operator.

## 9. Google Colab Overflow Compute Lane (`--lane colab`)

Configure `[colab]` in `peerswarm.toml` (`enabled = true`, `default_gpu = "G4"`, `max_concurrent_jobs = 2`, `default_cu_cap = 30.0`, `warn_low_balance_cu = 250.0`). There is **no artificial daily CU cap** (use monthly compute units intelligently and efficiently, guarded by per-job `--cu-cap`, concurrency caps, and zero-idle-burn teardown).

- **Local-first rule:** Always prefer immediately available local GPUs (`raptor`, `maxq`, `kakapo`, `cassowary`). Use `--lane colab` for overflow public-HF quantization, offline PyTorch/NumPy numerics/oracles, or single-GPU SM120 (`G4`) correctness/`compute-sanitizer` runs.
- **Hard exclusions:** Never use Colab for serving benchmarks, release cards, matched A/B runs, multi-GPU TP2/RDMA/SparkNest jobs, merge gates, or private >20 GB checkpoints.
- **Mandatory supervisor:** Always launch Colab jobs via `peerswarm job run --lane colab --name <slug> --cu-cap <N> [--gpu G4] [--max-run <secs>] [--sync-in local:remote] [--sync-out remote:local] -- <cmd>` — never call raw `colab new` / `colab run` from agents.
- **Zero-idle-burn & fail-closed orphan safety:** Every Colab job runs in an isolated per-job `--config <state_dir>/work/colab/job-<id>/sessions.json` under a durable supervisor that bounds **all** billed phases (`--sync-in`, remote execution, and `--sync-out`) by `--max-run`, `--cu-cap` (conservative account-wide CU balance delta when concurrent jobs overlap), and fail-closed usage telemetry, fails the job if a requested `--sync-out` fails, and unconditionally runs `colab stop -s <session>` + fail-closed `colab sessions` endpoint verification on every exit path. Concurrency capacity remains held until remote absence is positively verified (`teardown_verified = 1`). `peerswarm serve` auto-reaps **only** stale sessions with exact durable endpoint proof after `orphan_grace_secs` and alerts `master` for manual inspection on unproven/unknown assignments — never auto-stopping human or prefix-only sessions.
- **Secret hygiene & resumability:** Treat Colab VMs as untrusted — never copy `$HOME`, SSH keys, PeerSwarm tokens, or LLM API keys. Write resumable per-shard checkpoints and inspect status/cleanup with `peerswarm colab status [--live]` and `peerswarm colab reap [--dry-run] [--force]`.

