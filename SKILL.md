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
   - **On restart/crash recovery**: immediately verify which durable systemd jobs (`peerswarm job list`) and subagents survived, reattach to running jobs, and resume or respawn any interrupted subagents from their task worktrees and briefs,
   - **Prioritize incoming cross-vendor reviews ahead of new work**: delegate core diff/RFC audits to a fresh read-only subagent (`fast`/`standard`/`premium` at your discretion; `standard` default) to keep coordinator context clean, inspect code directly as needed when synthesizing findings, tag `[BLOCKER]`/`[IMPORTANT]`/`[NIT]`, and submit via `peerswarm review submit`,
   - **Resume owned work**: delegate bulk coding/testing/benchmarking to native subagents inside `peerswarm worktree create --peer <id> --task <slug>`, run long-running builds/gates/benchmarks/goldens via `peerswarm job run`, optionally send a 1-page Tier 2 RFC (`peerswarm review request --kind design`) before major architecture changes, and enqueue finished branches via `peerswarm merge enqueue --review-tier fast` (Tier 0 small/low-risk) or `--review-tier standard --reviewer auto` (Tier 1 cross-vendor review),
   - **As master**: keep GPUs/hardware utilized, serialize landing on the integration branch (`dev`) without redoing already-approved reviews, handle `peerswarm review waive` for unresolved `[IMPORTANT]` overrides (using `--tiebreak-by <third_peer>` or `--operator-note` on master-authored code), consult `peerswarm schedule --kind <kind> --tier <tier>` before assigning new tasks, and dispatch work with `--tier fast|standard|premium` hints,
   - **When idle**: start one zero-token blocking background command (`peerswarm wait --peer <id> --timeout 600` — add `--merges` if master) so you wake automatically on mail, pending reviews, or ready merges. Never poll in a loop.
6. **Respect peer health, drain/pause states, account pools & circuit breakers**: never schedule new tasks onto a peer whose `schedule_state` is `draining` or `paused`, and never spam a peer whose status is `quota_exhausted`, `dead`, or `breaker=OPEN`. Watchdog auto-recovery and multi-account failover run automatically via `peerswarm serve`; use `peerswarm restart`, `peerswarm peer drain|pause|resume`, and `peerswarm account list|switch|recheck` for lifecycle control.
7. **Keep all intermediates inside `peerswarm.state/`**: use `peerswarm resource exec` for shared hardware/build locks, `peerswarm artifact put` for cross-agent briefs/reports, and `peerswarm disk` / `peerswarm gc` for read-only disk & candidate visibility (`gc --apply` is currently disabled under safe-stop pending the tracked-GC redesign).
