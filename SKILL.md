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
5. **Drain your unread mail** (`peerswarm mail read <id> --ack --peer <id>`), check peer health (`peerswarm peer health`), live durable jobs (`peerswarm job list --all --peer <id>`), and subscription/cluster pacing (`peerswarm budget`), and either:
   - **On restart/crash recovery**: immediately verify which durable systemd jobs (`peerswarm job list`) and subagents survived, reattach to running jobs, and resume or respawn any interrupted subagents from their task worktrees and briefs,
   - **Resume owned work** (delegating bulk coding/testing/benchmarking to native subagents inside `peerswarm worktree create --peer <id> --task <slug>`, and running long-running builds/gates/benchmarks/goldens via `peerswarm job run` so they survive session restarts),
   - **As master**: keep GPUs/hardware utilized, drain `peerswarm merge list` before rebase risk climbs, consult `peerswarm schedule --kind <kind> --tier <tier>` before assigning new tasks (honoring `draining`/`paused` peers and the 20% last-account rule), and dispatch work with `--tier fast|standard|premium` hints,
   - **When idle**: start one zero-token blocking background command (`peerswarm wait --peer <id> --timeout 600` — add `--merges` if master) so you wake automatically when new mail arrives. Never poll in a loop.
6. **Respect peer health, drain/pause states, account pools & circuit breakers**: never schedule new tasks onto a peer whose `schedule_state` is `draining` or `paused`, and never spam a peer whose status is `quota_exhausted`, `dead`, or `breaker=OPEN`. Watchdog auto-recovery and multi-account failover run automatically via `peerswarm serve`; use `peerswarm restart`, `peerswarm peer drain|pause|resume`, and `peerswarm account list|switch|recheck` for lifecycle control.
7. **Keep all intermediates inside `peerswarm.state/`**: use `peerswarm resource exec` for shared hardware/build locks, `peerswarm artifact put` for cross-agent briefs/reports, and `peerswarm gc` to clean Rust targets and merged worktrees.
