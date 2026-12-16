---
name: peerswarm
description: Coordinate with peer AI CLI coordinators (agy, claude, codex) on this host via PeerSwarm SQLite mail, local PM, merge queues, fair resource leases, and worktree tooling. Trigger when the user says "activate peerswarm" or asks to check/coordinate swarm work.
---

# PeerSwarm Skill

When activated (e.g., user says **"activate peerswarm"**) or when coordinating multi-vendor work in a repository containing `peerswarm.toml`:

1. **Identify yourself**: check `$PEERSWARM_PEER` (or infer from your CLI: `agy`, `claude`, or `codex` matching `[peers.<id>]` in `peerswarm.toml`).
2. **Locate the binary**: use `peerswarm` on `PATH`, or `<repo>/peerswarm/target/release/peerswarm`. If missing, build it with `cargo build --release --manifest-path peerswarm/Cargo.toml`.
3. **Activate and inspect state immediately**:
   ```bash
   peerswarm activate --peer <your-peer-id>
   ```
4. **Read the operating handbook** at `peerswarm/PEERSWARM.md` (and the repository's `AGENTS.md` for project-specific engineering rules).
5. **Drain your unread mail & pending reviews first** (`peerswarm mail read <id> --ack --peer <id>`, `peerswarm review list --reviewer <id>`), check peer health (`peerswarm peer health`), live durable jobs (`peerswarm job list --all --peer <id>`), and subscription/cluster pacing (`peerswarm budget`), and:
   - **Standing peer-mail pre-authorization**: you are pre-authorized to send local `peerswarm mail send` messages, replies, review verdicts, merge handoffs, and item/duel coordinates (commit SHAs, branch/worktree/entry paths, artifact paths, checksums) directly to sibling swarm peers without asking the operator for permission. Never hold peer requests for approval in local scrollback or `message_user`; use `peerswarm ask create` strictly for genuine human decisions,
   - **On restart/crash recovery**: immediately verify which durable systemd jobs (`peerswarm job list`) and subagents survived, reattach to running jobs, and resume or respawn any interrupted subagents from their task worktrees and briefs,
   - **Prioritize incoming cross-vendor reviews ahead of new work**: delegate core diff/RFC audits to a fresh read-only subagent (`fast`/`standard`/`premium` at your discretion; `standard` default) to keep coordinator context clean, inspect code directly as needed when synthesizing findings, tag `[BLOCKER]`/`[IMPORTANT]`/`[NIT]`, and submit via `peerswarm review submit`,
   - **Resume owned work**: delegate bulk coding/testing/benchmarking to native subagents inside `peerswarm worktree create --peer <id> --task <slug>` (**1 subagent per item/PR** — let subagents end after their item/PR instead of reusing them across unrelated tasks; **hand off `premium` subagents to `standard`/mid-tier for build/gate/CI shepherding**, escalating back to a fresh `premium` subagent only if significant implementation rework returns), run long-running builds/gates/benchmarks/goldens via `peerswarm job run`, optionally send a 1-page Tier 2 RFC (`peerswarm review request --kind design`) before major architecture changes, and enqueue finished branches via `peerswarm merge enqueue --review-tier fast` (Tier 0 small/low-risk) or `--review-tier standard --reviewer auto` (Tier 1 cross-vendor review),
   - **As master**: keep GPUs/hardware utilized, serialize landing on the integration branch (`dev`) without redoing already-approved reviews, handle `peerswarm review waive` for unresolved `[IMPORTANT]` overrides (using `--tiebreak-by <third_peer>` or `--operator-note` on master-authored code), consult `peerswarm schedule --kind <kind> --tier <tier>` before assigning new tasks, and dispatch work with `--tier fast|standard|premium` hints,
   - **When waiting (zero-token, NEVER poll — enforce in every subagent brief!)**:
     - Waiting for mail/reviews/merges: run ONE blocking background `peerswarm wait --peer <id> --timeout 600` (add `--merges` if master).
     - Waiting for durable builds/gates/benchmarks/quant jobs (coordinators AND subagents): run ONE blocking `peerswarm job wait <id|name> --timeout 3600` (0 tokens while waiting), or exit the subagent after launching a multi-hour job and let the coordinator wake on completion.
     - **Never** run `sleep` loops, repeated `job list`/`job logs`/`ps`/`tail`/`nvidia-smi`/`mail inbox` polling, or repeated short-timeout `wait`/`wait_agent` loops — include this explicit no-polling rule in every subagent brief!
6. **Respect peer health, drain/pause states, account pools & circuit breakers**: never schedule new tasks onto a peer whose `schedule_state` is `draining` or `paused`, and never spam a peer whose status is `quota_exhausted`, `dead`, or `breaker=OPEN`. Watchdog auto-recovery and multi-account failover run automatically via `peerswarm serve`; use `peerswarm restart`, `peerswarm peer drain|pause|resume`, and `peerswarm account list|switch|recheck` for lifecycle control.
7. **Keep all intermediates inside `peerswarm.state/`**: use `peerswarm resource exec` for shared hardware/build locks, `peerswarm artifact put` for cross-agent briefs/reports, and `peerswarm disk` / `peerswarm gc --plan` for disk & candidate visibility (`gc --apply --actor <peer>` removes only non-live paths, with an audit row each).
