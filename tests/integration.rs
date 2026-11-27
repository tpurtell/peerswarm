use peerswarm::cli::Cli;
use peerswarm::config::Workspace;
use peerswarm::db::{open_workspace_db};
use peerswarm::{artifact, gc, mail, merge, pm, state, tmux};
use clap::Parser;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn setup_temp_repo() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();

    assert!(Command::new("git")
        .args(["init", "-b", "dev"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .args(["config", "user.email", "test@peerswarm.local"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .args(["config", "user.name", "PeerSwarm Test"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());

    let toml_cfg = r#"
[project]
name = "demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[tmux]
layout = "windows"
session_name = "ps-test-demo"
post_start_delay_ms = 500

[health]
nudge_cooldown_secs = 60
max_unacked_depth = 3
max_unacked_age_secs = 600
auto_nudge_on_mail = false

[github]
enabled = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
yolo = true
remote_control = true

[peers.agy.tiers]
fast = "gemini-4-hydrogen-high"
standard = "gemini-4-neon-high"
premium = "gemini-4-carbon-high"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
yolo = true
remote_control = true

[peers.claude.tiers]
fast = "sonnet"
standard = "opus"
premium = "fable"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
effort = "high"
yolo = true

[peers.codex.tiers]
fast = "gpt-6.2-sol"
standard = "gpt-6.2-sol"
premium = "gpt-6.2-astra"

[resources]
order = ["sparks", "gpu0", "gpu1", "seed-a", "seed-b", "build"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.seed-a]
capacity = 2

[resources.definitions.seed-b]
capacity = 2

[resources.definitions.build]
capacity = 2

[resources.pools.seeds]
members = ["seed-a", "seed-b"]
fallback = ["gpu1"]
"#;
    std::fs::write(root.join("peerswarm.toml"), toml_cfg).unwrap();
    std::fs::write(root.join(".gitignore"), "peerswarm.state/\n").unwrap();
    std::fs::write(root.join("README.md"), "# Demo\n").unwrap();

    assert!(Command::new("git")
        .args(["add", "."])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .args(["commit", "-m", "initial"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());

    (tmp, root)
}

fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_peerswarm"))
}

#[test]
fn test_init_discovery_from_nested_peer_worktree() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let report = state::init_workspace(&ws, false).unwrap();
    assert_eq!(report.created_worktrees.len(), 3);
    assert!(ws.db_path.is_file());
    assert!(ws.caches_dir.is_dir());
    assert!(ws.data_dir.is_dir());

    // Discovering from INSIDE agy's worktree MUST resolve back to the root repo & shared DB!
    let agy_wt = ws.peer_main_worktree("agy");
    assert!(agy_wt.join("peerswarm.toml").is_file());
    let ws_from_wt = Workspace::discover(Some(&agy_wt)).unwrap();
    assert_eq!(ws_from_wt.repo_root, root.canonicalize().unwrap());
    assert_eq!(ws_from_wt.db_path, ws.db_path);
}

#[test]
fn test_pm_milestones_items_deps_merges_and_artifacts() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    let ms = pm::create_milestone(&conn, "v7", "v7 release", true, None, None).unwrap();
    assert!(ms.is_active);

    let it1 = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Optimize MLA decode",
            body: "Target 15% speedup",
            kind: "perf",
            priority: "p0",
            tier: "premium",
            milestone: None,
            parent_id: None,
            owner_peer: Some("codex"),
            created_by: "agy",
            branch: None,
            labels: "kernel,sm120",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    assert_eq!(it1.milestone_id, Some(ms.id));
    assert_eq!(it1.tier, "premium");

    let it2 = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Wire benchmarks",
            body: "",
            kind: "task",
            priority: "p1",
            tier: "fast",
            milestone: Some("v7"),
            parent_id: Some(it1.id),
            owner_peer: Some("claude"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();

    pm::add_dep(&conn, it1.id, it2.id).unwrap();
    let (blocked_by, blocks) = pm::item_deps(&conn, it2.id).unwrap();
    assert_eq!(blocked_by, vec![it1.id]);
    assert!(blocks.is_empty());

    pm::claim_item(&conn, it1.id, "codex").unwrap();
    pm::add_comment(&conn, it1.id, "codex", "Measured +18% on SM120").unwrap();
    assert_eq!(pm::list_comments(&conn, it1.id).unwrap().len(), 1);

    let (art, full_path) = artifact::put_artifact(
        &ws,
        &conn,
        "mla-report.md",
        None,
        Some("# MLA +18%\n"),
        "report",
        Some(it1.id),
        Some("codex"),
        "bench results",
    )
    .unwrap();
    assert!(full_path.is_file());
    assert!(art.rel_path.starts_with("data/"));
    assert_eq!(artifact::list_artifacts(&conn, Some(it1.id), 10).unwrap().len(), 1);

    let mg = merge::enqueue_merge(
        &conn,
        Some(it1.id),
        "work/codex/mla-decode",
        "dev",
        Some("deadbeef"),
        "codex",
        "+18% C1 decode",
        None,
    )
    .unwrap();
    assert_eq!(pm::get_item(&conn, it1.id).unwrap().status, "review");

    merge::claim_merge(&conn, mg.id, "agy").unwrap();
    merge::set_merge_status(&conn, mg.id, "merged", "agy", Some("clean ff"), None, Some(42)).unwrap();
    let done_item = pm::get_item(&conn, it1.id).unwrap();
    assert_eq!(done_item.status, "done");
    assert_eq!(done_item.gh_pr_number, Some(42));
}

#[test]
fn test_mail_broadcast_breaker_warnings_and_reactive_wait() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Send broadcast from agy -> all (expands to claude & codex)
    let res = mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "agy",
            to_target: "all",
            kind: "status",
            priority: "normal",
            subject: "Milestone v7 open",
            body: "Let's roll",
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();
    assert_eq!(res.messages.len(), 2);
    assert_eq!(mail::inbox(&conn, "claude", true, 10).unwrap().len(), 1);
    assert_eq!(mail::inbox(&conn, "codex", true, 10).unwrap().len(), 1);

    // Ack claude's message
    let claude_msg = mail::inbox(&conn, "claude", true, 10).unwrap()[0].clone();
    mail::read_message(&conn, claude_msg.id, true, Some("claude")).unwrap();
    assert!(mail::inbox(&conn, "claude", true, 10).unwrap().is_empty());

    // Spawn blocking `peerswarm wait --peer claude` and verify immediate wake on incoming mail!
    let bin = bin_path();
    let root_clone = root.clone();
    let waiter = thread::spawn(move || {
        Command::new(&bin)
            .args([
                "--root",
                root_clone.to_str().unwrap(),
                "--json",
                "wait",
                "--peer",
                "claude",
                "--timeout",
                "10",
                "--poll-ms",
                "100",
            ])
            .output()
            .unwrap()
    });

    thread::sleep(Duration::from_millis(350));
    // Verify waiter_pid was registered and peer shows status=waiting
    let health = tmux::probe_peer_health(&ws, &conn, "claude").unwrap();
    assert!(health.waiter_alive);
    assert_eq!(health.status, "waiting");

    let send_t = Instant::now();
    mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "agy",
            to_target: "claude",
            kind: "assign",
            priority: "high",
            subject: "Review PR",
            body: "Please inspect diff",
            item_id: None,
            tier_hint: Some("standard"),
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();

    let out = waiter.join().unwrap();
    assert!(out.status.success(), "wait failed: {}", String::from_utf8_lossy(&out.stderr));
    assert!(send_t.elapsed() < Duration::from_secs(3), "wait should wake promptly");
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["woken"], true);
    assert_eq!(v["unread_messages"].as_array().unwrap().len(), 1);
}

#[test]
fn test_tui_screen_classifier_patterns() {
    assert_eq!(
        tmux::classify_screen("agy", "Gemini 4 Neon (High)\nSome answer.\n❯ \n").0,
        "idle"
    );
    assert_eq!(
        tmux::classify_screen("agy", "● [09:32:53] sleep 30 running\n❯ \n● [09:32:53] sleep 30 running\n").0,
        "busy"
    );
    assert_eq!(
        tmux::classify_screen("agy", "Error: Eligibility check failed: UNAVAILABLE (code 503)\n").0,
        "rate_limited"
    );
    assert_eq!(
        tmux::classify_screen("codex", "API Error: usage_limit_reached resets_in_seconds=259200\n").0,
        "quota_exhausted"
    );
    assert_eq!(
        tmux::classify_screen("claude", "You've hit your weekly limit. Please try again later.\n").0,
        "quota_exhausted"
    );
    assert_eq!(
        tmux::classify_screen("claude", "⠋ Thinking... (esc to interrupt)\n").0,
        "busy"
    );
}

#[test]
fn test_resource_scheduler_fifo_counting_backfill_nesting_preflight_and_signals() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let bin = bin_path();

    // 1. Preflight failure exits 78 without running command
    let pf = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu0",
            "--preflight",
            "exit 1",
            "--",
            "echo",
            "should-not-run",
        ])
        .output()
        .unwrap();
    assert_eq!(pf.status.code(), Some(78));
    assert!(pf.stdout.is_empty());

    // 2. Canonical lock ordering + compat env vars exported
    let env_out = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu1,sparks",
            "--",
            "bash",
            "-c",
            "echo $PEERSWARM_LOCKS_HELD:$CUTEAFD_HW_LOCKS_HELD",
        ])
        .output()
        .unwrap();
    assert!(env_out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&env_out.stdout).trim(),
        "sparks,gpu1:sparks,gpu1"
    );

    // 3. Nested non-gate hold is refused with exit 77; nested inside --gate succeeds for declared & fails 77 for undeclared
    let nested_bad = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu0",
            "--",
            bin.to_str().unwrap(),
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu1",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert_eq!(nested_bad.code(), Some(77));

    let nested_gate_ok = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "sparks,gpu0",
            "--gate",
            "--",
            bin.to_str().unwrap(),
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu0",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert!(nested_gate_ok.success());

    let nested_gate_undeclared = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu0",
            "--gate",
            "--",
            bin.to_str().unwrap(),
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu1",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert_eq!(nested_gate_undeclared.code(), Some(77));

    // 4. Counting slots (build capacity = 2): 2 concurrent succeed, 3rd times out with --wait 1 (exit 75)
    let ready1 = root.join("hold1.json");
    let ready2 = root.join("hold2.json");
    let mut h1 = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "build",
            "--ready-file",
            ready1.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    let mut h2 = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "build",
            "--ready-file",
            ready2.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&ready1, 5);
    wait_for_file(&ready2, 5);

    let third = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "build",
            "--wait",
            "1",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert_eq!(third.code(), Some(75));

    // Kill h1 & h2 with SIGKILL -> dead PID auto-reaping immediately frees both slots!
    let _ = h1.kill();
    let _ = h1.wait();
    let _ = h2.kill();
    let _ = h2.wait();

    let after_reap = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "build",
            "--exclusive",
            "--wait",
            "2",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert!(after_reap.success());

    // 5. Pool picking balances least-loaded seed
    let seed_ready = root.join("seed-a.json");
    let mut sh = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "seed-a",
            "--ready-file",
            seed_ready.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&seed_ready, 5);
    let picked = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "pick",
            "--pool",
            "seeds",
        ])
        .output()
        .unwrap();
    assert!(picked.status.success());
    assert_eq!(String::from_utf8_lossy(&picked.stdout).trim(), "seed-b");
    let _ = sh.kill();
    let _ = sh.wait();

    // 6. Bounded backfill: H holds gpu0 with --max-run 120; W waits for gpu0+gpu1;
    //    short bounded job B (--max-run 2, stop-grace 1) on gpu1 backfills ahead of W!
    let gpu0_ready = root.join("gpu0-bounded.json");
    let mut holder = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "gpu0",
            "--max-run",
            "120",
            "--stop-grace",
            "5",
            "--ready-file",
            gpu0_ready.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&gpu0_ready, 5);

    let mut waiter = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu0,gpu1",
            "--wait",
            "30",
            "--",
            "true",
        ])
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(400));

    let backfilled = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu1",
            "--wait",
            "3",
            "--max-run",
            "5",
            "--stop-grace",
            "2",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert!(backfilled.success(), "bounded short job should backfill ahead of blocked multi-lock waiter");

    // Unbounded job on gpu1 MUST NOT backfill ahead of waiter (times out with 75)
    let unbounded = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu1",
            "--wait",
            "1",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert_eq!(unbounded.code(), Some(75));

    let _ = waiter.kill();
    let _ = waiter.wait();
    let _ = holder.kill();
    let _ = holder.wait();

    // 7. --max-run enforces hard bound (exits 124)
    let overrun = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "gpu0",
            "--max-run",
            "1",
            "--stop-grace",
            "1",
            "--",
            "sleep",
            "30",
        ])
        .status()
        .unwrap();
    assert_eq!(overrun.code(), Some(124));
}

#[test]
fn test_worktree_lifecycle_and_safe_gc() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, false).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Create a task worktree (inherits dev commit, so it is clean & already merged into dev)
    let wt = state::create_task_worktree(&ws, &conn, "codex", "cleanup-test", None, None, None, false).unwrap();
    let wt_path = PathBuf::from(&wt.path);
    assert!(wt_path.is_dir());

    // Create a fake Rust target dir inside caches/builds/foo/target
    let fake_target = ws.caches_dir.join("builds/foo/target");
    std::fs::create_dir_all(fake_target.join("debug")).unwrap();
    std::fs::write(fake_target.join("CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
    std::fs::write(fake_target.join("debug/blob.bin"), vec![0u8; 4096]).unwrap();

    // Dry-run GC sees both target and merged worktree but deletes nothing
    let dry = gc::run_gc(
        &ws,
        &conn,
        &gc::GcOptions {
            apply: false,
            clean_targets: true,
            clean_merged_worktrees: true,
            stale_builds_days: None,
            include_remotes: false,
        },
    )
    .unwrap();
    assert!(dry.dry_run);
    assert!(dry.actions.iter().any(|a| a.kind == "rust_target"));
    assert!(dry.actions.iter().any(|a| a.kind == "merged_worktree"));
    assert!(fake_target.exists());
    assert!(wt_path.exists());

    // Apply GC removes both cleanly while leaving peer main worktrees intact!
    let applied = gc::run_gc(
        &ws,
        &conn,
        &gc::GcOptions {
            apply: true,
            clean_targets: true,
            clean_merged_worktrees: true,
            stale_builds_days: None,
            include_remotes: false,
        },
    )
    .unwrap();
    assert!(!applied.dry_run);
    assert!(!fake_target.exists());
    assert!(!wt_path.exists());
    assert!(ws.peer_main_worktree("agy").is_dir());
    assert!(ws.peer_main_worktree("claude").is_dir());
    assert!(ws.peer_main_worktree("codex").is_dir());

    // Verify CLI help works cleanly for root & key subcommands
    let parsed = Cli::try_parse_from(["peerswarm", "status", "--json"]).unwrap();
    assert!(parsed.json);
}

fn wait_for_file(path: &Path, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if path.is_file() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {}", path.display());
}

#[test]
fn test_tmux_fake_cli_launch_health_nudge_and_circuit_breaker() {
    if !tmux::tmux_available() {
        return;
    }
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    let sess_name = format!("ps-it-{}", std::process::id());

    // Fake CLI script that prints an idle prompt, then reads input lines
    let fake_cli = root.join("fake-cli.sh");
    std::fs::write(
        &fake_cli,
        "#!/usr/bin/env bash\nprintf 'FakeCLI ready\\n❯ \\n'\nwhile IFS= read -r line; do\n  echo \"GOT:$line\"\n  printf '❯ \\n'\ndone\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let quota_cli = root.join("quota-cli.sh");
    std::fs::write(
        &quota_cli,
        "#!/usr/bin/env bash\nprintf 'API Error: usage_limit_reached resets_in_seconds=86400\\n'\nsleep 30\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&quota_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let cfg = format!(
        r#"
[project]
name = "tmuxtest"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[tmux]
layout = "windows"
session_name = "{sess_name}"
post_start_delay_ms = 300

[health]
nudge_cooldown_secs = 120
max_unacked_depth = 5
max_unacked_age_secs = 600
auto_nudge_on_mail = true

[peers.agy]
cli = "custom"
vendor = "google"
executable = "{}"
model = "fake-neon"
yolo = true

[peers.codex]
cli = "custom"
vendor = "openai"
executable = "{}"
model = "fake-sol"
yolo = true
"#,
        fake_cli.display(),
        quota_cli.display()
    );
    std::fs::write(root.join("peerswarm.toml"), cfg).unwrap();

    struct TmuxCleanup(String);
    impl Drop for TmuxCleanup {
        fn drop(&mut self) {
            let _ = Command::new("tmux")
                .args(["kill-session", "-t", &self.0])
                .output();
        }
    }
    let _cleanup = TmuxCleanup(sess_name.clone());

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    let plans = tmux::launch_peers(&ws, &conn, None, true, false, false).unwrap();
    assert_eq!(plans.len(), 2);
    thread::sleep(Duration::from_millis(700));

    // agy should be detected as idle, codex as quota_exhausted with OPEN circuit breaker!
    let agy_h = tmux::probe_peer_health(&ws, &conn, "agy").unwrap();
    assert!(agy_h.pane_alive);
    assert_eq!(agy_h.status, "idle");
    assert_eq!(agy_h.breaker_state, "closed");

    let codex_h = tmux::probe_peer_health(&ws, &conn, "codex").unwrap();
    assert!(codex_h.pane_alive);
    assert_eq!(codex_h.status, "quota_exhausted");
    assert_eq!(codex_h.breaker_state, "open");

    // Nudge to codex MUST be suppressed by circuit breaker
    let n_codex = tmux::maybe_nudge_peer(&ws, &conn, "codex", None, false).unwrap();
    assert!(!n_codex.nudged);
    assert!(n_codex.reason.contains("OPEN"));

    // First nudge to idle agy succeeds; immediate second nudge suppressed by cooldown
    let n1 = tmux::maybe_nudge_peer(&ws, &conn, "agy", Some("hello-nudge"), false).unwrap();
    assert!(n1.nudged);
    let n2 = tmux::maybe_nudge_peer(&ws, &conn, "agy", Some("spam-nudge"), false).unwrap();
    assert!(!n2.nudged);
    assert!(n2.reason.contains("cooldown"));

    thread::sleep(Duration::from_millis(300));
    let screen = tmux::capture_pane(&ws.tmux_target_for("agy"), 50).unwrap();
    assert!(screen.contains("GOT:hello-nudge"), "screen was:\n{screen}");

    tmux::stop_peers(&ws, &conn, None, true).unwrap();
}
