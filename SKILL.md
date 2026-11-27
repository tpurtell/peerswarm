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
5. **Drain your unread mail** (`peerswarm mail read <id> --ack --peer <id>`), check peer health (`peerswarm peer health`) and subscription/cluster pacing (`peerswarm budget`), and either:
   - **Resume owned work** (delegating bulk coding/testing/benchmarking to your vendor's native subagents inside isolated task worktrees created via `peerswarm worktree create --peer <id> --task <slug>`),
   - **As master**: keep GPUs/hardware utilized, drain `peerswarm merge list` before rebase risk climbs, route work according to `peerswarm budget` pacing (moderating a vendor only when its last account drops ≤ 20%), and dispatch tasks with appropriate `--tier fast|standard|premium` hints,
   - **When idle**: start one zero-token blocking background command (`peerswarm wait --peer <id> --timeout 600` — add `--merges` if master) so you wake automatically when new mail arrives. Never poll in a loop.
6. **Respect peer health, account pools & circuit breakers**: never spam a peer whose status is `quota_exhausted`, `dead`, or `breaker=OPEN`. Multi-account failover is handled automatically by the background collector (`peerswarm serve`); use `peerswarm account list|switch|recheck` if operator intervention or manual re-probing is needed.
7. **Keep all intermediates inside `peerswarm.state/`**: use `peerswarm resource exec` for shared hardware/build locks, `peerswarm artifact put` for cross-agent briefs/reports, and `peerswarm gc` to clean Rust targets and merged worktrees.
