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
5. **Drain your unread mail** (`peerswarm mail read <id> --ack --peer <id>`), check peer health (`peerswarm peer health`), and either:
   - **Resume owned work** (delegating bulk coding/testing/benchmarking to your vendor's native subagents inside isolated task worktrees created via `peerswarm worktree create --peer <id> --task <slug>`),
   - **As master**: triage unassigned items, coordinate cluster resources, drain `peerswarm merge list`, and dispatch work with appropriate `--tier fast|standard|premium` hints,
   - **When idle**: start one zero-token blocking background command (`peerswarm wait --peer <id> --timeout 600` — add `--merges` if master) so you wake automatically when new mail arrives. Never poll in a loop.
6. **Respect peer health & circuit breakers**: never spam a peer whose status is `quota_exhausted`, `dead`, or `breaker=OPEN`. Route urgent work to healthy peers or report the outage to the master/operator.
7. **Keep all intermediates inside `peerswarm.state/`**: use `peerswarm resource exec` for shared hardware/build locks, `peerswarm artifact put` for cross-agent briefs/reports, and `peerswarm gc` to clean Rust targets and merged worktrees.
