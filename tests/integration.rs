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

    let plans = tmux::launch_peers(&ws, &conn, None, true, false, false, true).unwrap();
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

    tmux::stop_peers(&ws, &conn, None, true, false).unwrap();
}

#[test]
fn test_watchdog_auto_recovery_restart_and_intentional_stop() {
    if !tmux::tmux_available() {
        eprintln!("skipping watchdog tmux test: tmux unavailable");
        return;
    }

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    let sess_name = format!("ps-wdog-{}", std::process::id());

    let fake_cli = root.join("fake-wdog-cli.sh");
    std::fs::write(
        &fake_cli,
        "#!/usr/bin/env bash\nprintf 'BOOT PID=%s\\n>\\n' \"$$\"\nwhile IFS= read -r line; do\n  printf 'RX:%s\\n>\\n' \"$line\"\ndone\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let cfg = format!(
        r#"
[project]
name = "wdogtest"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[tmux]
layout = "windows"
session_name = "{sess_name}"
remain_on_exit = true

[watchdog]
auto_restart = true
max_restarts_per_window = 3
restart_window_secs = 600
base_backoff_secs = 1
ready_timeout_secs = 6

[peers.agy]
cli = "custom"
vendor = "google"
executable = "{}"
model = "fake-neon"
yolo = true
"#,
        fake_cli.display()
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
    let _cleanup = TmuxCleanup(sess_name);

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // 1. Launch with auto-activate ON -> receives kickoff prompt once idle
    let plans = tmux::launch_peers(&ws, &conn, None, true, false, true, true).unwrap();
    assert_eq!(plans.len(), 1);
    thread::sleep(Duration::from_millis(600));
    let screen1 = tmux::capture_pane(&ws.tmux_target_for("agy"), 50).unwrap();
    assert!(screen1.contains("RX:activate peerswarm"), "expected auto-kickoff, got:\n{screen1}");

    // 2. Simulate unexpected crash (kill pane PID directly without `peerswarm stop`)
    let h1 = tmux::probe_peer_health(&ws, &conn, "agy").unwrap();
    assert_eq!(h1.desired_state, "running");
    let pid1 = h1.pane_pid.unwrap();
    unsafe {
        libc::kill(pid1 as libc::pid_t, libc::SIGKILL);
    }
    thread::sleep(Duration::from_millis(500));
    let h_dead = tmux::probe_peer_health(&ws, &conn, "agy").unwrap();
    assert!(!h_dead.pane_alive);

    // 3. Watchdog detects unexpected exit and auto-restarts + sends CrashRecovery kickoff!
    let recovered = tmux::check_and_recover_crashed_peers(&ws, &conn).unwrap();
    assert_eq!(recovered, vec!["agy".to_string()]);
    thread::sleep(Duration::from_millis(2000));
    let h_rec = tmux::probe_peer_health(&ws, &conn, "agy").unwrap();
    assert!(h_rec.pane_alive);
    assert_eq!(h_rec.restart_count, 1);
    let screen2 = tmux::capture_pane(&ws.tmux_target_for("agy"), 50).unwrap();
    assert!(
        screen2.contains("watchdog auto-restarted"),
        "expected crash-recovery kickoff, got:\n{screen2}"
    );

    // 4. Managed restart (`peerswarm restart --kill --reason "CLI upgrade"`)
    let rst = tmux::restart_peers(&ws, &conn, Some("agy"), true, false, true, "CLI upgrade").unwrap();
    assert_eq!(rst.len(), 1);
    assert!(rst[0].used_sigkill);
    assert!(rst[0].recovery_prompt_sent);
    thread::sleep(Duration::from_millis(500));
    let screen3 = tmux::capture_pane(&ws.tmux_target_for("agy"), 50).unwrap();
    assert!(
        screen3.contains("CLI upgrade"),
        "expected managed restart recovery prompt, got:\n{screen3}"
    );

    // 5. Intentional `peerswarm stop` sets desired_state='stopped' -> watchdog MUST NOT restart it!
    tmux::stop_peers(&ws, &conn, None, true, false).unwrap();
    let rec_stopped = tmux::get_peer_record(&conn, "agy").unwrap();
    assert_eq!(rec_stopped.desired_state, "stopped");
    let recovered_after_stop = tmux::check_and_recover_crashed_peers(&ws, &conn).unwrap();
    assert!(recovered_after_stop.is_empty());
}

#[test]
fn test_drain_pause_resume_and_schedule_advisor() {
    use peerswarm::{schedule, usage};

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Drain claude -> excluded from new scheduling while staying active for existing work
    schedule::set_schedule_state(&ws, &conn, "claude", "draining", Some("winding down plan")).unwrap();
    let adv1 = schedule::recommend_peer(&ws, &conn, "feature", "standard", Some("Add parser"), true).unwrap();
    let cl1 = adv1.candidates.iter().find(|c| c.peer_id == "claude").unwrap();
    assert!(!cl1.eligible);
    assert_eq!(cl1.schedule_state, "draining");
    assert_ne!(adv1.recommended_peer.as_deref(), Some("claude"));

    // Pause codex too -> only agy remains eligible
    schedule::set_schedule_state(&ws, &conn, "codex", "paused", Some("CLI update")).unwrap();
    let adv2 = schedule::recommend_peer(&ws, &conn, "perf", "premium", None, true).unwrap();
    assert_eq!(adv2.recommended_peer.as_deref(), Some("agy"));

    // Resume all; put claude at 15% (last account -> MODERATE) vs codex at 90% -> codex beats claude on feature
    schedule::set_schedule_state(&ws, &conn, "claude", "active", None).unwrap();
    schedule::set_schedule_state(&ws, &conn, "codex", "active", None).unwrap();
    usage::set_account_quota(&conn, "claude", "default", Some(15.0), None, None).unwrap();
    usage::set_account_quota(&conn, "codex", "default", Some(90.0), None, None).unwrap();
    let adv3 = schedule::recommend_peer(&ws, &conn, "feature", "standard", None, true).unwrap();
    assert_eq!(adv3.recommended_peer.as_deref(), Some("codex"));
}

#[test]
fn test_durable_jobs_logs_wait_and_failure_alert() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // 1. Successful detached job
    let ok_job = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            name: "smoke-ok".into(),
            peer_id: Some("codex".into()),
            host: None,
            item_id: None,
            workdir: Some(root.clone()),
            locks: vec![],
            exclusive: false,
            max_run: None,
            brief_path: None,
            notify_master: false,
            sync: false,
            sync_slug: None,
            command: vec!["bash".into(), "-lc".into(), "echo HELLO_DURABLE_JOB".into()],
        },
    )
    .unwrap();
    let (done_ok, timed_out) = jobs::wait_job(&ws, &conn, &ok_job.id.to_string(), 15).unwrap();
    assert!(!timed_out);
    assert_eq!(done_ok.status, "succeeded");
    assert_eq!(done_ok.exit_code, Some(0));
    let log_txt = jobs::read_job_logs(&ws, &conn, &ok_job.id.to_string(), 50).unwrap();
    assert!(log_txt.contains("HELLO_DURABLE_JOB"), "log was:\n{log_txt}");

    // 2. Failing detached job automatically alerts owner AND master so GPUs don't sit idle
    let fail_job = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            name: "smoke-fail".into(),
            peer_id: Some("codex".into()),
            host: None,
            item_id: None,
            workdir: Some(root.clone()),
            locks: vec![],
            exclusive: false,
            max_run: None,
            brief_path: None,
            notify_master: true,
            sync: false,
            sync_slug: None,
            command: vec!["bash".into(), "-lc".into(), "echo BOOM_FAIL >&2; exit 7".into()],
        },
    )
    .unwrap();
    let (done_fail, timed_out2) = jobs::wait_job(&ws, &conn, &fail_job.id.to_string(), 15).unwrap();
    assert!(!timed_out2);
    assert_eq!(done_fail.status, "failed");
    assert_eq!(done_fail.exit_code, Some(7));

    let codex_inbox = mail::inbox(&conn, "codex", true, 10).unwrap();
    assert!(
        codex_inbox.iter().any(|m| m.kind == "alert" && m.subject.contains("smoke-fail")),
        "expected failure alert mail to codex, got: {:?}",
        codex_inbox
    );
    let master_inbox = mail::inbox(&conn, "agy", true, 10).unwrap();
    assert!(
        master_inbox.iter().any(|m| m.kind == "alert" && m.subject.contains("smoke-fail")),
        "expected failure alert mail to master agy, got: {:?}",
        master_inbox
    );
}

#[test]
fn test_subagent_brief_extraction_across_three_vendors() {
    use peerswarm::usage;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // 1. Claude subagent file + parent Agent tool_use
    let cl_sub = ws.work_dir.join("agent-a123.jsonl");
    let cl_sub_line = r#"{"timestamp":"2026-11-28T02:00:00Z","agentId":"a123","type":"user","querySource":"agent:builtin:Explore","message":{"role":"user","content":"Audit CUDA graph prewarm invariants across all families."}}"#;
    std::fs::write(&cl_sub, format!("{cl_sub_line}\n")).unwrap();
    usage::tail_claude_jsonl(&conn, "claude", "default", &cl_sub, true).unwrap();

    // 2. Agy invoke_subagent in transcript.jsonl
    let agy_tr = ws.work_dir.join("agy-sub-tr.jsonl");
    let agy_line = r#"{"step_index":5,"created_at":"2026-11-28T02:01:00Z","model":"gemini-4-neon-xhigh","input_tokens":5000,"output_tokens":300,"tool_calls":[{"name":"invoke_subagent","args":{"Role":"Kernel Auditor","TypeName":"research","Model":"pro","Prompt":"Inspect NVFP4 W4A4 scale layout on SM120."}}]}"#;
    std::fs::write(&agy_tr, format!("{agy_line}\n")).unwrap();
    usage::tail_agy_jsonl(&conn, "agy", "default", &agy_tr, false).unwrap();

    // 3. Codex spawn_agent
    let cx_tr = ws.work_dir.join("codex-sub.jsonl");
    let cx_line = r#"{"timestamp":"2026-11-28T02:02:00Z","type":"response_item","payload":{"type":"function_call","name":"spawn_agent","call_id":"call_99","arguments":"{\"role\":\"worker\",\"nickname\":\"rust-gate\",\"message\":\"Fix cpu-gate test regression in rust workspace.\"}"}}"#;
    std::fs::write(&cx_tr, format!("{cx_line}\n")).unwrap();
    usage::tail_codex_jsonl(&conn, "codex", "default", &cx_tr).unwrap();

    let subs = usage::list_subagents(&conn, None, 20).unwrap();
    assert_eq!(subs.len(), 3, "expected 3 tracked subagents, got {:?}", subs);
    assert!(subs.iter().any(|s| s.peer_id == "claude" && s.brief.contains("CUDA graph prewarm")));
    assert!(subs.iter().any(|s| s.peer_id == "agy" && s.name == "Kernel Auditor" && s.brief.contains("NVFP4 W4A4")));
    assert!(subs.iter().any(|s| s.peer_id == "codex" && s.name == "rust-gate" && s.brief.contains("cpu-gate")));

    // 4. Codex v0.172+ server-encrypted spawn_agent (`gAAAAA...` Fernet blob) + SubAgentActivity
    // must use plaintext `task_name` / `agent_path`, strip ciphertext from DB, link child rollout
    // tokens + worker updates, and mark completed cleanly.
    let cx_enc_parent = ws.work_dir.join("rollout-2026-11-29T14-21-34-01a225f7-4f37-7800-bc3b-97916eb4c348.jsonl");
    let fernet = "gAAAAABrC9DYFR_ACH6PqPYanvlTrG-YEsck-MIobh8xeuNpKI2k1vTt8YmTStt4erYrEyW1ljY_TutJvkjNC968XzbaeEiVXViBnM3BovoQBCYouceXhN2cRtx4SpZa";
    let parent_lines = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({
            "timestamp": "2026-11-29T07:14:32.401Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "name": "spawn_agent",
                "call_id": "call_enc_1",
                "arguments": serde_json::json!({"task_name": "f4_mimo_qwen", "message": fernet}).to_string()
            }
        }),
        serde_json::json!({
            "timestamp": "2026-11-29T07:14:32.467Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "SubAgentActivity",
                    "id": "call_enc_1",
                    "kind": "started",
                    "model": "gpt-6.2-sol",
                    "reasoning_effort": "high",
                    "agent_thread_id": "01a22627-cd5b-7aa1-b2b2-e8c4a7f35d6b",
                    "agent_path": "/root/f4_mimo_qwen"
                }
            }
        }),
        serde_json::json!({
            "timestamp": "2026-11-29T07:18:00.000Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "SubAgentActivity",
                    "id": "subagent-completed-1",
                    "kind": "completed",
                    "agent_thread_id": "01a22627-cd5b-7aa1-b2b2-e8c4a7f35d6b",
                    "agent_path": "/root/f4_mimo_qwen"
                }
            }
        }),
    );
    std::fs::write(&cx_enc_parent, parent_lines).unwrap();
    usage::tail_codex_jsonl(&conn, "codex", "default", &cx_enc_parent).unwrap();

    let cx_enc_child = ws.work_dir.join("rollout-2026-11-29T15-14-32-01a22627-cd5b-7aa1-b2b2-e8c4a7f35d6b.jsonl");
    let child_lines = format!(
        "{}\n{}\n",
        serde_json::json!({
            "timestamp": "2026-11-29T07:15:10.000Z",
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "Split fused QKV writers across MiMo and Qwen cleanly; unit tests pass."}]
            }
        }),
        serde_json::json!({
            "timestamp": "2026-11-29T07:15:12.000Z",
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {"total_tokens": 250000},
                    "last_token_usage": {"input_tokens": 240000, "cached_input_tokens": 200000, "cache_write_input_tokens": 0, "output_tokens": 10000}
                }
            }
        }),
    );
    std::fs::write(&cx_enc_child, child_lines).unwrap();
    usage::tail_codex_jsonl(&conn, "codex", "default", &cx_enc_child).unwrap();

    let subs2 = usage::list_subagents(&conn, Some("codex"), 20).unwrap();
    let f4 = subs2.iter().find(|s| s.id == "codex:01a22627-cd5b-7aa1-b2b2-e8c4a7f35d6b").expect("canonical codex subagent");
    assert!(!subs2.iter().any(|s| s.id == "codex:call_enc_1"), "temp call_id row must be deduplicated");
    assert_eq!(f4.name, "f4_mimo_qwen");
    assert_eq!(f4.model, "gpt-6.2-sol (high)");
    assert_eq!(f4.status, "completed");
    assert_eq!(f4.total_tokens, 250000);
    assert!(!f4.brief.contains("gAAAAA"), "ciphertext must never leak into brief: {}", f4.brief);
    assert!(f4.brief.contains("Split fused QKV writers"), "worker plaintext summary expected: {}", f4.brief);
}

#[test]
fn test_usage_parsers_real_cli_outputs_and_screen_classifiers() {
    use chrono::{TimeZone, Utc};
    use peerswarm::usage;

    let now = Utc.with_ymd_and_hms(2026, 11, 27, 12, 30, 0).unwrap();

    // 1. Exact captured Google Antigravity `agy /usage` output
    let agy_raw = r#"
└ Models & Quota

  Account: tpurtell@gmail.com

GEMINI MODELS
  Models within this group: Gemini 4 Neon, Gemini 4 Carbon

  Weekly Limit Remaining
    [█████████████████████████████████████░░░░░░░░░░░░░] 74.37%
    Refreshes in 5d 18h 30m

  Five Hour Limit Remaining
    [██████████████████████████████████████████████░░░░] 92.43%
    Refreshes in 30m

CLAUDE AND GPT MODELS
  Weekly Limit Remaining
    [██████████████████████████████████████████████████] 100.00%
    Quota available
"#;
    let agy = usage::parse_agy_usage(agy_raw, now).expect("agy parsed");
    assert!((agy.weekly_remaining_pct.unwrap() - 74.37).abs() < 0.01);
    assert!((agy.five_hour_remaining_pct.unwrap() - 92.43).abs() < 0.01);
    assert!((agy.secondary_pool_remaining_pct.unwrap() - 100.0).abs() < 0.01);
    assert_eq!(agy.account_label.as_deref(), Some("tpurtell@gmail.com"));
    assert_eq!(agy.five_hour_resets_at.as_deref(), Some("2026-11-27T13:00:00Z"));
    assert_eq!(agy.weekly_resets_at.as_deref(), Some("2026-12-03T07:00:00Z"));

    // 2. Exact captured Anthropic `claude /usage` output (41% used -> 59% remaining)
    let claude_raw = r#"
   Settings  Status   Config   Usage   Stats

   Current week (all models)
   ████████████████████▌                              41% used
   Resets Nov 28, 10am (Asia/Taipei)

   Current week (Fable)
                                                      0% used
   Resets Nov 28, 10am (Asia/Taipei)
"#;
    let cl = usage::parse_claude_usage(claude_raw, now).expect("claude parsed");
    assert!((cl.weekly_remaining_pct.unwrap() - 59.0).abs() < 0.01);
    assert!((cl.secondary_pool_remaining_pct.unwrap() - 100.0).abs() < 0.01);
    assert_eq!(cl.weekly_resets_at.as_deref(), Some("2026-11-28T02:00:00Z"));

    // 3. Exact captured OpenAI `codex /status` output
    let codex_raw = r#"
  Account:             tpurtell@gmail.com (Pro 500)
  Weekly limit:        [██████████████████░░] 88% left (resets 3:41 AM on 2 Dec)
  Credits:             56777 credits
"#;
    let cx = usage::parse_codex_usage(codex_raw, now).expect("codex parsed");
    assert!((cx.weekly_remaining_pct.unwrap() - 88.0).abs() < 0.01);
    assert_eq!(cx.credits_balance, Some(56777.0));
    assert!(cx.weekly_resets_at.is_some());

    // 4. Codex bottom status bar passive scrape
    let codex_bar = "› Ask Codex to do anything\n  GPT-6.2-Sol high · /tmp/x · Context 100% left · weekly 88% left · 0 out\n";
    let cx_bar = usage::parse_status_bar_usage("codex", codex_bar, now).expect("codex bar");
    assert!((cx_bar.weekly_remaining_pct.unwrap() - 88.0).abs() < 0.01);

    // 5. Screen classifiers for real placeholder prompts & trust dialogs
    assert_eq!(tmux::classify_screen("codex", codex_bar).0, "idle");
    assert_eq!(
        tmux::classify_screen("claude", "❯\u{a0}Try \"write a test for sparkinfer\"\n").0,
        "idle"
    );
    assert_eq!(
        tmux::classify_screen(
            "claude",
            "Quick safety check: Is this a project you created?\n ❯ No, exit\n   Yes, I trust this folder\n"
        )
        .0,
        "asking"
    );
}

#[test]
fn test_multi_account_moderation_and_bidirectional_failover() {
    use chrono::{Duration as ChronoDuration, Utc};
    use peerswarm::{accounts, usage};

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    let cfg = r#"
[project]
name = "accttest"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[budget]
moderate_below_pct = 20.0
conserve_below_pct = 8.0
failover_below_pct = 3.0
auto_failover = true
failover_cooldown_secs = 1800

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
plan_usd = 200

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[[peers.claude.accounts]]
id = "tpurtell"
plan_usd = 200

[[peers.claude.accounts]]
id = "vimoin"
plan_usd = 200
env = { CLAUDE_SECURESTORAGE_CONFIG_DIR = "~/.claude-vimoin" }
"#;
    std::fs::write(root.join("peerswarm.toml"), cfg).unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    let future_reset = (Utc::now() + ChronoDuration::days(2))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let past_reset = (Utc::now() - ChronoDuration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    // Scenario A: tpurtell at 15% while vimoin is unchecked standby -> FULL (no premature throttling!)
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(15.0), None, Some(future_reset.clone())).unwrap();
    let rep_a = usage::compute_budget_report(&ws, &conn).unwrap();
    let cl_a = rep_a.peers.iter().find(|p| p.peer_id == "claude").unwrap();
    assert_eq!(cl_a.routing_status, "FULL");
    assert_eq!(cl_a.standby_accounts_ready, 1);

    // Scenario B: tpurtell drops to 2% -> FAILOVER_READY, candidate is vimoin
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(2.0), None, Some(future_reset.clone())).unwrap();
    let rep_b = usage::compute_budget_report(&ws, &conn).unwrap();
    let cl_b = rep_b.peers.iter().find(|p| p.peer_id == "claude").unwrap();
    assert_eq!(cl_b.routing_status, "FAILOVER_READY");

    let list_b = accounts::list_accounts(&conn, Some("claude")).unwrap();
    let cand = accounts::pick_failover_candidate(&list_b, 3.0, 1800, Utc::now()).unwrap();
    assert_eq!(cand.account_id, "vimoin");

    // Switch to vimoin, mark tpurtell exhausted, put vimoin at 18% -> NOW MODERATE (last account <= 20%)!
    let sw = accounts::switch_account(&ws, &conn, "claude", Some("vimoin"), "test failover", false, false).unwrap();
    assert_eq!(sw.from_account, "tpurtell");
    assert_eq!(sw.to_account, "vimoin");
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(0.0), None, Some(future_reset.clone())).unwrap();
    usage::set_account_quota(&conn, "claude", "vimoin", Some(18.0), None, Some(future_reset.clone())).unwrap();

    let rep_c = usage::compute_budget_report(&ws, &conn).unwrap();
    let cl_c = rep_c.peers.iter().find(|p| p.peer_id == "claude").unwrap();
    assert_eq!(cl_c.routing_status, "MODERATE");
    assert!((cl_c.routing_weight - 0.5).abs() < 0.01);

    // Scenario D: Both exhausted with future resets -> EXHAUSTED and no ping-pong failover candidate
    usage::set_account_quota(&conn, "claude", "vimoin", Some(0.0), None, Some(future_reset.clone())).unwrap();
    let list_d = accounts::list_accounts(&conn, Some("claude")).unwrap();
    assert!(accounts::pick_failover_candidate(&list_d, 3.0, 1800, Utc::now()).is_none());
    let rep_d = usage::compute_budget_report(&ws, &conn).unwrap();
    assert_eq!(
        rep_d.peers.iter().find(|p| p.peer_id == "claude").unwrap().routing_status,
        "EXHAUSTED"
    );

    // Scenario E: tpurtell's Saturday reset arrives (past_reset) -> bidirectional switch back to tpurtell!
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(0.0), None, Some(past_reset)).unwrap();
    let list_e = accounts::list_accounts(&conn, Some("claude")).unwrap();
    let cand_back = accounts::pick_failover_candidate(&list_e, 3.0, 1800, Utc::now()).unwrap();
    assert_eq!(cand_back.account_id, "tpurtell");

    // Scenario F: Manual recheck clears exhaustion flags
    let re = accounts::recheck_accounts(&ws, &conn, Some("claude"), false).unwrap();
    assert_eq!(re.len(), 1);
    let after_recheck = accounts::list_accounts(&conn, Some("claude")).unwrap();
    assert!(after_recheck.iter().all(|a| !a.exhausted));
}

#[test]
fn test_incremental_jsonl_token_tailers() {
    use peerswarm::usage;
    use std::io::Write;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Claude JSONL (streaming duplicate msg id + final stop_reason)
    let cl_path = ws.work_dir.join("claude-test.jsonl");
    let cl_line1 = r#"{"timestamp":"2026-11-27T11:00:00Z","message":{"id":"msg_1","model":"claude-opus-5-5","stop_reason":null,"usage":{"input_tokens":10,"cache_read_input_tokens":1000,"cache_creation_input_tokens":50,"output_tokens":5}}}"#;
    let cl_line2 = r#"{"timestamp":"2026-11-27T11:00:01Z","message":{"id":"msg_1","model":"claude-opus-5-5","stop_reason":"end_turn","usage":{"input_tokens":10,"cache_read_input_tokens":1000,"cache_creation_input_tokens":50,"output_tokens":200,"output_tokens_details":{"thinking_tokens":80}}}}"#;
    std::fs::write(&cl_path, format!("{cl_line1}\n{cl_line2}\n")).unwrap();
    let (d1, t1) = usage::tail_claude_jsonl(&conn, "claude", "default", &cl_path, true).unwrap();
    assert_eq!(d1, 1);
    assert_eq!(t1, 1260);
    // Re-running without new bytes must yield 0
    let (d2, t2) = usage::tail_claude_jsonl(&conn, "claude", "default", &cl_path, true).unwrap();
    assert_eq!((d2, t2), (0, 0));

    // Codex JSONL with token_count + rate_limits
    let cx_path = ws.work_dir.join("codex-test.jsonl");
    let cx_line = r#"{"timestamp":"2026-11-27T11:05:00Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"total_tokens":50000},"last_token_usage":{"input_tokens":40000,"cached_input_tokens":38000,"cache_write_input_tokens":0,"output_tokens":500,"reasoning_output_tokens":100}},"rate_limits":{"primary":{"used_percent":12.0,"window_minutes":10080,"resets_at":1796154060},"credits":{"balance":"56777.0"}}}}"#;
    std::fs::write(&cx_path, format!("{cx_line}\n")).unwrap();
    let (cd, ct, crl) = usage::tail_codex_jsonl(&conn, "codex", "default", &cx_path).unwrap();
    assert_eq!((cd, ct, crl), (1, 40500, 1));

    // Agy transcript JSONL + incremental append
    let agy_path = ws.work_dir.join("transcript.jsonl");
    let agy_line1 = r#"{"step_index":1,"created_at":"2026-11-27T11:10:00Z","model":"gemini-4-neon-xhigh","input_tokens":10000,"cache_read_tokens":5000,"output_tokens":800}"#;
    std::fs::write(&agy_path, format!("{agy_line1}\n")).unwrap();
    let (ad1, at1) = usage::tail_agy_jsonl(&conn, "agy", "default", &agy_path, false).unwrap();
    assert_eq!((ad1, at1), (1, 15800));
    let mut f = std::fs::OpenOptions::new().append(true).open(&agy_path).unwrap();
    writeln!(f, r#"{{"step_index":2,"created_at":"2026-11-27T11:11:00Z","model":"gemini-4-neon-xhigh","input_tokens":2000,"cache_read_tokens":0,"output_tokens":400}}"#).unwrap();
    let (ad2, at2) = usage::tail_agy_jsonl(&conn, "agy", "default", &agy_path, false).unwrap();
    assert_eq!((ad2, at2), (1, 2400));
}

#[test]
fn test_dashboard_http_readonly_endpoints_and_security() {
    use peerswarm::server;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let _ = mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "agy",
            to_target: "codex",
            subject: "Dashboard test packet",
            body: "Verify replay & snapshot",
            kind: "assign",
            priority: "high",
            item_id: None,
            tier_hint: Some("premium"),
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();
    let (art, _art_path) = artifact::put_artifact(
        &ws,
        &conn,
        "hello.md",
        None,
        Some("artifact body ok"),
        "note",
        None,
        Some("agy"),
        "test",
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let stop_bg = Arc::clone(&stop);
    let ver_bg = Arc::clone(&ver);
    let ws_bg = ws.clone();
    let handle = thread::spawn(move || {
        let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
    });

    let http_req = |raw: &str| -> String {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        buf
    };

    // 1. GET / serves Mission Control HTML
    let root_resp = http_req("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(root_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(root_resp.contains("PeerSwarm Mission Control"));

    // 2. GET /api/snapshot returns valid JSON with our mail & peers
    let snap_resp = http_req("GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(snap_resp.starts_with("HTTP/1.1 200 OK"));
    let (_, snap_body) = snap_resp.split_once("\r\n\r\n").unwrap();
    let snap_v: serde_json::Value = serde_json::from_str(snap_body).unwrap();
    assert_eq!(snap_v["project"], "demo");
    assert_eq!(snap_v["mail"][0]["subject"], "Dashboard test packet");

    // 3. GET /api/replay returns chronological frames
    let rep_resp = http_req("GET /api/replay?hours=6 HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(rep_resp.starts_with("HTTP/1.1 200 OK"));
    let (_, rep_body) = rep_resp.split_once("\r\n\r\n").unwrap();
    let rep_v: serde_json::Value = serde_json::from_str(rep_body).unwrap();
    assert!(rep_v["frames"].as_array().unwrap().iter().any(|f| f["category"] == "mail"));

    // 4. GET /api/artifact returns valid file & blocks path traversal
    let ok_art = http_req(&format!(
        "GET /api/artifact?path={} HTTP/1.1\r\nHost: localhost\r\n\r\n",
        art.rel_path
    ));
    assert!(ok_art.starts_with("HTTP/1.1 200 OK"));
    assert!(ok_art.contains("artifact body ok"));
    let bad_art = http_req("GET /api/artifact?path=../../etc/passwd HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(bad_art.starts_with("HTTP/1.1 403 Forbidden"));

    // 5. Mutating POST is strictly refused (405 Method Not Allowed)
    let post_resp = http_req("POST /api/snapshot HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n");
    assert!(post_resp.starts_with("HTTP/1.1 405 Method Not Allowed"));

    // 6. PWA manifest, service worker, PNG icons & Operator Inbox authenticated POST flow
    let man_resp = http_req("GET /manifest.webmanifest HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(man_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(man_resp.contains("\"display\":\"standalone\""));
    let sw_resp = http_req("GET /sw.js HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(sw_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(sw_resp.contains("showNotification"));

    // Create a linked PM item and an Operator Ask -> verify ticket mirroring & auth guard
    let linked_it = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Close GH #2941?",
            body: "Paired A/B done",
            kind: "bug",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("agy"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: Some(2941),
            gh_pr_number: None,
        },
    )
    .unwrap();
    let ask = peerswarm::operator::create_ask(
        &ws,
        &conn,
        peerswarm::operator::CreateAskInput {
            from_peer: "codex",
            subject: "Close GH #2941?",
            body: "Paired A/B disproved regression.",
            recommendation: Some("Close #2941"),
            options: vec!["Close #2941 (Recommended)".into(), "Keep open".into()],
            item_id: Some(linked_it.id),
            gh_issue_number: None,
            priority: "high",
            artifact_path: None,
            mirror_github: false,
            send_push: false,
        },
    )
    .unwrap();
    assert_eq!(ask.gh_issue_number, Some(2941));
    let comments = pm::list_comments(&conn, linked_it.id).unwrap();
    assert!(
        comments.iter().any(|c| c.body.contains("[Operator Ask #1]")),
        "expected ask mirrored onto item_comments"
    );

    // Unauthenticated POST to /api/operator/reply must be rejected with 401
    let reply_body = format!(r#"{{"id":{},"answer":"Close #2941"}}"#, ask.id);
    let unauth_resp = http_req(&format!(
        "POST /api/operator/reply HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        reply_body.len(),
        reply_body
    ));
    assert!(unauth_resp.starts_with("HTTP/1.1 401 Unauthorized"));

    // Authenticated POST succeeds, marks answered, mirrors decision to ticket, and mails requester + master
    let keys = peerswarm::push::ensure_operator_keys(&ws).unwrap();
    let ok_reply = http_req(&format!(
        "POST /api/operator/reply HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        reply_body.len(),
        reply_body
    ));
    assert!(ok_reply.starts_with("HTTP/1.1 200 OK"), "reply resp: {ok_reply}");
    let updated_ask = peerswarm::operator::get_ask(&conn, ask.id).unwrap();
    assert_eq!(updated_ask.status, "answered");
    assert_eq!(updated_ask.answer.as_deref(), Some("Close #2941"));
    let comments2 = pm::list_comments(&conn, linked_it.id).unwrap();
    assert!(comments2.iter().any(|c| c.body.contains("[Operator Decision #1]")));
    let agy_inbox = mail::inbox(&conn, "agy", true, 10).unwrap();
    assert!(agy_inbox.iter().any(|m| m.kind == "decision" && m.subject.contains("Close GH #2941?")));

    // Authenticated POST /api/operator/send delivers mail to master/peers
    let send_body = r#"{"to":"master","priority":"high","subject":"Add ERNIE 5.5 Flash","body":"Please add to v8 backlog."}"#;
    let ok_send = http_req(&format!(
        "POST /api/operator/send HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        send_body.len(),
        send_body
    ));
    assert!(ok_send.starts_with("HTTP/1.1 200 OK"), "send resp: {ok_send}");
    let agy_inbox2 = mail::inbox(&conn, "agy", true, 10).unwrap();
    assert!(agy_inbox2.iter().any(|m| m.subject == "Add ERNIE 5.5 Flash"));

    // 7. RFC 8291 Web Push encryption + VAPID JWT generation smoke check
    let vapid_hdr = peerswarm::push::build_vapid_auth_header(
        "https://web.push.apple.com/QBS123456",
        &keys,
    )
    .unwrap();
    assert!(vapid_hdr.starts_with("vapid t="));
    assert!(vapid_hdr.contains(&format!(", k={}", keys.vapid_public_key)));
    // Encrypt against our own VAPID pubkey as a valid P-256 point + 16-byte auth secret
    let auth_b64 = "AAAAAAAAAAAAAAAAAAAAAA"; // 16 zero bytes in base64url
    let ct = peerswarm::push::encrypt_web_push_payload(
        &keys.vapid_public_key,
        auth_b64,
        br#"{"title":"hi","body":"test"}"#,
    )
    .unwrap();
    assert!(ct.len() > 86 + 16, "RFC 8188 header (86B) + ciphertext + 16B GCM tag");
    assert_eq!(ct[20], 65, "RFC 8188 keyid length must be 65 bytes (uncompressed P-256)");

    // 8. LLM summary cache + JSON parser + snapshot integration
    let (st, sm) = peerswarm::summarizer::parse_llm_json_response(
        r#"{"choices":[{"message":{"content":"{\"short_title\":\"ERNIE 5.5 RFC Review\",\"summary\":\"Auditing HCA and 3-stage dSpark layout invariants.\"}"}}]}"#,
    )
    .unwrap();
    assert_eq!(st, "ERNIE 5.5 RFC Review");
    assert!(sm.contains("3-stage dSpark"));
    peerswarm::summarizer::upsert_summary(
        &conn,
        "pulse",
        "live",
        "abc12345",
        &st,
        &sm,
        "deepseek-v4-flash",
    )
    .unwrap();
    let snap2_resp = http_req("GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let (_, snap2_body) = snap2_resp.split_once("\r\n\r\n").unwrap();
    let snap2_v: serde_json::Value = serde_json::from_str(snap2_body).unwrap();
    assert_eq!(snap2_v["summaries"]["pulse"]["live"]["short_title"], "ERNIE 5.5 RFC Review");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_cross_vendor_code_review_merge_and_waiver_governance() {
    use peerswarm::{review, schedule};

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Create item owned by codex
    let it = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Optimize KV admission arena",
            body: "Tighten arena math",
            kind: "perf",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("codex"),
            created_by: "agy",
            branch: Some("work/codex/kv-arena"),
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();

    // Schedule advisor with --exclude codex never recommends codex
    let adv = schedule::recommend_peer_with_excludes(
        &ws,
        &conn,
        "review",
        "standard",
        None,
        true,
        &["codex".to_string()],
    )
    .unwrap();
    assert_ne!(adv.recommended_peer.as_deref(), Some("codex"));
    assert!(adv.recommended_peer.is_some());

    // Tier 0 fast-track merge enqueue works cleanly
    let fast_mg = merge::enqueue_merge_with_review(
        &conn,
        None,
        "work/codex/doc-typo",
        "dev",
        Some("1111111"),
        "codex",
        "fast",
        None,
        "Fix option doc typo",
        None,
    )
    .unwrap();
    assert_eq!(fast_mg.review_tier, "fast");
    assert!(fast_mg.reviewer_peer.is_none());

    // Tier 1 standard merge enqueue + auto-pick cross-vendor reviewer
    let mg = merge::enqueue_merge_with_review(
        &conn,
        Some(it.id),
        "work/codex/kv-arena",
        "dev",
        Some("2222222"),
        "codex",
        "standard",
        None,
        "Arena math verified",
        None,
    )
    .unwrap();

    // Same-peer self-review is refused
    let self_err = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "codex",
            requested_tier: "standard",
            merge_id: Some(mg.id),
            item_id: Some(it.id),
            branch: None,
            head_sha: None,
            artifact_path: None,
            summary: "Self check",
            send_mail: false,
            no_probe: true,
        },
    );
    assert!(self_err.is_err());

    // Request review from claude explicitly
    let req1 = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "standard",
            merge_id: Some(mg.id),
            item_id: Some(it.id),
            branch: None,
            head_sha: None,
            artifact_path: None,
            summary: "Please audit arena bounds",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    let r1 = &req1.reviews[0];
    assert_eq!(r1.round, 1);
    assert_eq!(r1.reviewer_peer, "claude");
    assert_eq!(r1.branch.as_deref(), Some("work/codex/kv-arena"));
    assert_eq!(merge::get_merge(&conn, mg.id).unwrap().reviewer_peer.as_deref(), Some("claude"));

    // Reviewer received high-priority review mail
    let claude_inbox = mail::inbox(&conn, "claude", true, 10).unwrap();
    assert!(claude_inbox.iter().any(|m| m.kind == "review" && m.priority == "high"));

    // Cannot approve when blockers > 0
    assert!(review::submit_review(
        &ws,
        &conn,
        review::SubmitReviewInput {
            id: r1.id,
            actor: "claude",
            verdict: "approve",
            actual_tier: Some("standard"),
            blockers_count: 1,
            important_count: 1,
            nits_count: 2,
            summary: "Overflow on tail page",
            report_path: None,
            send_mail: false,
        }
    )
    .is_err());

    // Submit changes_requested
    let r1_done = review::submit_review(
        &ws,
        &conn,
        review::SubmitReviewInput {
            id: r1.id,
            actor: "claude",
            verdict: "changes_requested",
            actual_tier: Some("standard"),
            blockers_count: 1,
            important_count: 1,
            nits_count: 2,
            summary: "[BLOCKER] tail page overflow; [IMPORTANT] tighten lock scope",
            report_path: None,
            send_mail: true,
        },
    )
    .unwrap();
    assert_eq!(r1_done.status, "changes_requested");
    assert_eq!(r1_done.blockers_count, 1);

    // Master cannot waive blockers without --allow-blocker-waive
    assert!(review::waive_review(
        &ws,
        &conn,
        review::WaiveReviewInput {
            id: r1.id,
            actor: "agy",
            reason: "ship anyway",
            tiebreak_by: None,
            operator_note: false,
            allow_blocker_waive: false,
            send_mail: false,
        }
    )
    .is_err());

    // Round 2 after fixing blocker -> approve automatically promotes merge to `approved` & notifies master!
    let req2 = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "standard",
            merge_id: Some(mg.id),
            item_id: Some(it.id),
            branch: None,
            head_sha: Some("3333333"),
            artifact_path: None,
            summary: "Fixed tail page overflow",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(req2.reviews[0].round, 2);

    let r2_done = review::submit_review(
        &ws,
        &conn,
        review::SubmitReviewInput {
            id: req2.reviews[0].id,
            actor: "claude",
            verdict: "approved",
            actual_tier: Some("fast"),
            blockers_count: 0,
            important_count: 0,
            nits_count: 1,
            summary: "Clean fix, 1 optional nit",
            report_path: None,
            send_mail: true,
        },
    )
    .unwrap();
    assert_eq!(r2_done.status, "approved");
    assert_eq!(r2_done.actual_tier.as_deref(), Some("fast"));
    let mg_after = merge::get_merge(&conn, mg.id).unwrap();
    assert_eq!(mg_after.status, "approved");
    assert!(review::has_approved_or_waived_review(&conn, mg.id).unwrap());

    // Master received ready-to-land notification mail
    let agy_inbox = mail::inbox(&conn, "agy", true, 20).unwrap();
    assert!(agy_inbox.iter().any(|m| m.subject.contains("Ready to land")));

    // Symmetric governance when MASTER (`agy`) authors code and wants to waive a peer's [IMPORTANT] finding
    let agy_mg = merge::enqueue_merge_with_review(
        &conn,
        None,
        "work/agy/mla-fuse",
        "dev",
        Some("4444444"),
        "agy",
        "standard",
        None,
        "Fuse MLA stage",
        None,
    )
    .unwrap();
    let agy_rev = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "agy",
            reviewer_spec: "codex",
            requested_tier: "standard",
            merge_id: Some(agy_mg.id),
            item_id: None,
            branch: None,
            head_sha: None,
            artifact_path: None,
            summary: "MLA fuse audit",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap()
    .reviews
    .remove(0);

    review::submit_review(
        &ws,
        &conn,
        review::SubmitReviewInput {
            id: agy_rev.id,
            actor: "codex",
            verdict: "changes_requested",
            actual_tier: Some("standard"),
            blockers_count: 0,
            important_count: 1,
            nits_count: 0,
            summary: "[IMPORTANT] Prefer separate helper for SM121",
            report_path: None,
            send_mail: false,
        },
    )
    .unwrap();

    // Non-master cannot waive
    assert!(review::waive_review(
        &ws,
        &conn,
        review::WaiveReviewInput {
            id: agy_rev.id,
            actor: "codex",
            reason: "not master",
            tiebreak_by: None,
            operator_note: false,
            allow_blocker_waive: false,
            send_mail: false,
        }
    )
    .is_err());

    // Master cannot silently self-waive without --tiebreak-by or --operator-note
    assert!(review::waive_review(
        &ws,
        &conn,
        review::WaiveReviewInput {
            id: agy_rev.id,
            actor: "agy",
            reason: "Keeping unified path",
            tiebreak_by: None,
            operator_note: false,
            allow_blocker_waive: false,
            send_mail: false,
        }
    )
    .is_err());

    // Master CAN waive with third-vendor tiebreak (`claude`)
    let waived = review::waive_review(
        &ws,
        &conn,
        review::WaiveReviewInput {
            id: agy_rev.id,
            actor: "agy",
            reason: "Unified path avoids divergence; claude concurred",
            tiebreak_by: Some("claude"),
            operator_note: false,
            allow_blocker_waive: false,
            send_mail: true,
        },
    )
    .unwrap();
    assert_eq!(waived.status, "waived");
    assert_eq!(waived.waived_by.as_deref(), Some("agy"));
    assert!(waived.waive_reason.unwrap().contains("[tiebreak: claude]"));
    assert_eq!(merge::get_merge(&conn, agy_mg.id).unwrap().status, "approved");
}

#[test]
fn test_design_rfc_broadcast_reroute_and_dashboard_snapshot() {
    use peerswarm::{review, schedule, server};

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Pause claude -> design RFC `--to all` skips paused peer cleanly
    schedule::set_schedule_state(&ws, &conn, "claude", "paused", Some("CLI upgrade")).unwrap();

    let (rfc_art, _) = artifact::put_artifact(
        &ws,
        &conn,
        "rdma-rfc.md",
        None,
        Some("# 1-page RFC: Zero-copy RDMA ring\n"),
        "brief",
        None,
        Some("agy"),
        "Design RFC",
    )
    .unwrap();

    let req = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "design",
            author_peer: "agy",
            reviewer_spec: "all",
            requested_tier: "premium",
            merge_id: None,
            item_id: None,
            branch: None,
            head_sha: None,
            artifact_path: Some(&rfc_art.rel_path),
            summary: "RDMA zero-copy ring RFC",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(req.reviews.len(), 1);
    assert_eq!(req.reviews[0].reviewer_peer, "codex");
    assert_eq!(req.reviews[0].kind, "design");
    assert_eq!(req.reviews[0].requested_tier, "premium");
    assert!(req.warnings.iter().any(|w| w.contains("paused peer 'claude'")));

    // Resume claude, then reroute the pending review automatically away from codex -> must pick claude
    schedule::set_schedule_state(&ws, &conn, "claude", "active", None).unwrap();
    let rerouted = review::reroute_review(
        &ws,
        &conn,
        req.reviews[0].id,
        "auto",
        "agy",
        Some("codex busy"),
        true,
    )
    .unwrap();
    assert_eq!(rerouted.reviewer_peer, "claude");

    // Verify dashboard snapshot includes reviews array
    let snap_raw = server::build_snapshot_json(&ws).unwrap();
    let snap_v: serde_json::Value = serde_json::from_str(&snap_raw).unwrap();
    let revs = snap_v["reviews"].as_array().unwrap();
    assert_eq!(revs.len(), 1);
    assert_eq!(revs[0]["kind"], "design");
    assert_eq!(revs[0]["reviewer_peer"], "claude");
}

#[test]
fn test_external_gpu_db_idle_alert_swarm_log_and_fork_worktree() {
    use peerswarm::{db, server, usage};

    let (tmp, root) = setup_temp_repo();

    // 1. Create a mock gpu-powerd-webui (nvidiatempgraph) SQLite DB
    let ext_db = tmp.path().join("gpu_monitor.db");
    {
        let ext = rusqlite::Connection::open(&ext_db).unwrap();
        ext.execute_batch(
            "CREATE TABLE samples (
                ts INTEGER NOT NULL, host TEXT NOT NULL, gpu INTEGER NOT NULL,
                name TEXT, temp REAL, util REAL, mem_used REAL, mem_total REAL,
                power REAL, mem_unified INTEGER NOT NULL DEFAULT 0, power_limit REAL,
                PRIMARY KEY (ts, host, gpu)
            );
            CREATE TABLE host_samples (
                ts INTEGER NOT NULL, host TEXT NOT NULL, cpu_percent REAL,
                ram_available REAL, ram_total REAL, PRIMARY KEY (ts, host)
            );
            CREATE TABLE disk_samples (
                ts INTEGER NOT NULL, host TEXT NOT NULL, path TEXT NOT NULL,
                available REAL, total REAL, PRIMARY KEY (ts, host, path)
            );",
        )
        .unwrap();
        let now_ms = chrono::Utc::now().timestamp_millis();
        ext.execute(
            "INSERT INTO samples VALUES (?1, 'local', 0, 'RTX PRO 6000', 40.0, 2.0, 1.5, 96.0, 25.0, 0, 600.0)",
            rusqlite::params![now_ms],
        )
        .unwrap();
        ext.execute(
            "INSERT INTO samples VALUES (?1, 'oliver', 0, 'RTX PRO 6000 Max-Q', 45.0, 80.0, 40.0, 96.0, 220.0, 0, 300.0)",
            rusqlite::params![now_ms],
        )
        .unwrap();
        ext.execute(
            "INSERT INTO host_samples VALUES (?1, 'local', 12.5, 180.0, 256.0)",
            rusqlite::params![now_ms],
        )
        .unwrap();
        ext.execute(
            "INSERT INTO disk_samples VALUES (?1, 'local', '/', 1200.0, 7300.0)",
            rusqlite::params![now_ms],
        )
        .unwrap();
    }

    // Append [telemetry] config pointing at mock external DB
    let mut cfg = std::fs::read_to_string(root.join("peerswarm.toml")).unwrap();
    cfg.push_str(&format!(
        "\n[telemetry]\nexternal_gpu_db = {:?}\nhost_aliases = {{ local = \"raptor\", oliver = \"maxq\" }}\nalert_hosts = [\"raptor\"]\nidle_alert_mins = 20\nidle_util_threshold_pct = 10.0\nidle_alert_cooldown_mins = 60\n",
        ext_db.display().to_string()
    ));
    std::fs::write(root.join("peerswarm.toml"), cfg).unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Sample fleet GPUs read-only from external DB
    let recs = usage::sample_gpus(&ws, &conn).unwrap();
    assert_eq!(recs.len(), 2);
    assert!(recs.iter().any(|r| r.host == "raptor" && r.mem_total_mb == 98304));
    assert!(recs.iter().any(|r| r.host == "maxq" && (r.util_pct - 80.0).abs() < 0.1));

    // Budget GPU avg should reflect alert_hosts ("raptor" = 2.0%), NOT diluted by maxq (80.0%)
    let rep = usage::compute_budget_report(&ws, &conn).unwrap();
    assert_eq!(rep.cluster.gpu_avg_util_pct, Some(2.0));

    // Snapshot includes host_telemetry (CPU/RAM/disk) from external DB
    let snap_raw = server::build_snapshot_json(&ws).unwrap();
    let snap_v: serde_json::Value = serde_json::from_str(&snap_raw).unwrap();
    let ht = snap_v["host_telemetry"].as_array().unwrap();
    assert_eq!(ht.len(), 1);
    assert_eq!(ht[0]["host"], "raptor");
    assert_eq!(ht[0]["disks"][0]["path"], "/");

    // Open an item, backdate gpu_idle_since to 30m ago -> idle alert mails master once & logs to swarm.log
    pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Run ERNIE card benchmark",
            body: "",
            kind: "perf",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("codex"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    assert!(!usage::evaluate_gpu_idle_alert(&ws, &conn).unwrap()); // seeds gpu_idle_since
    let old_ts = (chrono::Utc::now() - chrono::Duration::minutes(35))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    db::set_meta(&conn, "gpu_idle_since", &old_ts).unwrap();
    assert!(usage::evaluate_gpu_idle_alert(&ws, &conn).unwrap());
    // Second call respects cooldown
    assert!(!usage::evaluate_gpu_idle_alert(&ws, &conn).unwrap());
    let agy_mail = mail::inbox(&conn, "agy", true, 10).unwrap();
    assert!(agy_mail.iter().any(|m| m.subject.contains("GPU idle alert")));
    let log_tail = db::read_swarm_log_tail(&ws, 20);
    assert!(log_tail.iter().any(|l| l.contains("[gpu-idle]")));

    // 2. External fork repo worktree inside peerswarm.state/peers/codex/tasks/
    let fork_dir = tmp.path().join("sparkinfer-fork");
    std::fs::create_dir_all(&fork_dir).unwrap();
    assert!(Command::new("git").args(["init", "-b", "master"]).current_dir(&fork_dir).status().unwrap().success());
    assert!(Command::new("git").args(["config", "user.email", "t@t"]).current_dir(&fork_dir).status().unwrap().success());
    assert!(Command::new("git").args(["config", "user.name", "t"]).current_dir(&fork_dir).status().unwrap().success());
    std::fs::write(fork_dir.join("kernel.py"), "x = 1\n").unwrap();
    assert!(Command::new("git").args(["add", "."]).current_dir(&fork_dir).status().unwrap().success());
    assert!(Command::new("git").args(["commit", "-m", "init"]).current_dir(&fork_dir).status().unwrap().success());

    let wt = state::create_task_worktree_for_repo(
        &ws,
        &conn,
        "codex",
        "ernie-kernel",
        None,
        None,
        None,
        false,
        Some(&fork_dir),
    )
    .unwrap();
    assert!(Path::new(&wt.path).join("kernel.py").is_file());
    let listed = state::list_worktrees(&ws, &conn, Some("codex")).unwrap();
    assert!(listed.iter().any(|w| w.task_slug.as_deref() == Some("ernie-kernel")));
    state::remove_worktree(&ws, &conn, "ernie-kernel", false).unwrap();
    assert!(!Path::new(&wt.path).exists());

    // 3. Regression: healthy Codex `/status` output ("Weekly limit: 78% left" + "information on rate limits")
    // must classify as `idle`, NEVER false-positive `quota_exhausted` or `rate_limited`!
    let codex_status_screen = r#"
/status

  >_ OpenAI Codex (v0.172.0)

  Visit https://chatgpt.com/settings/usage for up-to-date
  information on rate limits and credits

  Context window:      95% left (32.9K used / 475K)
  Weekly limit:        [████████████████░░░░] 78% left (resets 3:41 AM on 2 Dec)
  Credits:             56777 credits

› Ask Codex to do anything

  GPT-6.2-Sol high · Context 95% left · weekly 78% left · 0 out
"#;
    let (cls, diag) = tmux::classify_screen("codex", codex_status_screen);
    assert_eq!(cls, "idle", "healthy Codex /status must be idle, got {cls} ({diag:?})");

    // 4. Regression: Codex child subagent view ("Direct input is disabled") must be detected and
    // classified as idle (with diagnostic) rather than starting, so nudges switch back to Main.
    let codex_subagent_screen = r#"
• Completed analysis of merged-wave kernel.

■ This sub-agent is controlled by its parent. Direct input is disabled.

  GPT-6.2-Sol high · ~/Developer/cuteafd · /root/regression_audit [explorer]
"#;
    assert!(tmux::is_codex_subagent_view(codex_subagent_screen));
    assert!(!tmux::is_codex_subagent_view(codex_status_screen));
    let (s_cls, s_diag) = tmux::classify_screen("codex", codex_subagent_screen);
    assert_eq!(s_cls, "idle");
    assert!(s_diag.unwrap_or_default().contains("subagent"));

    // 5. Hardware/gate queue backlog advisory surfaces in `budget` and `schedule`
    let now_s = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for i in 0..4 {
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
             VALUES (?1, 0, 0, 'queued', ?2, 1, 'codex', 'bench', ?3)",
            rusqlite::params![r#"["gpu0"]"#, 900000 + i, now_s],
        )
        .unwrap();
    }
    let adv = peerswarm::schedule::recommend_peer(&ws, &conn, "perf", "standard", Some("bench"), true).unwrap();
    assert!(
        adv.hw_queue_warning
            .as_deref()
            .unwrap_or("")
            .contains("HIGH hardware/gate queue backlog"),
        "expected HIGH hw_queue_warning, got {:?}",
        adv.hw_queue_warning
    );
    assert!(
        adv.gpu_advisory.is_none(),
        "should not warn GPUs underutilized when waiters are already queued"
    );
}

fn setup_mock_ssh(root: &Path, bin: &Path, resource_name: &str) -> (PathBuf, String) {
    let mock_dir = root.join("mock-ssh");
    let mock_bin = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();
    let ssh_path = mock_bin.join("ssh");
    let script = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
MOCK_DIR={mock_dir}
PS_BIN={ps_bin}
PS_ROOT={ps_root}
RES_NAME={res_name}

# Parse ssh flags (-n, -o opt) to locate HOST and REMOTE_CMD
while [ "$#" -gt 0 ]; do
    case "$1" in
        -n|-T|-t|-q|-v|-f|-N) shift ;;
        -o|-p|-i|-l|-F|-W|-J) shift 2 ;;
        --) shift; break ;;
        -*) shift ;;
        *) break ;;
    esac
done
HOST="${{1:-}}"
shift || true
REMOTE_CMD="$*"

held_slots() {{
    "$PS_BIN" --root "$PS_ROOT" --json resource status 2>/dev/null | python3 -c "import json,sys; d=json.load(sys.stdin); rs=[r['held_slots'] for r in d['resources'] if r['name']=='$RES_NAME']; print(rs[0] if rs else -1)" 2>/dev/null || echo -1
}}

printf 'CALL host=%s cmd=%s\n' "$HOST" "$REMOTE_CMD" >> "$MOCK_DIR/ssh_calls.log"

if [ -f "$MOCK_DIR/hang_host_$HOST" ]; then
    sleep 10
    exit 255
fi

if [ -f "$MOCK_DIR/partitioned" ] || [ -f "$MOCK_DIR/partitioned_$HOST" ]; then
    echo "ssh: connect to host $HOST: Connection timed out" >&2
    exit 255
fi

if [[ "$REMOTE_CMD" == *"PEERSWARM_LAYOUT_PROBE"* ]]; then
    echo "REMOTE_UNITS_DIR=/tmp"
    exit 0
fi

extract_claim_unit() {{
    printf '%s' "$1" | sed -n 's|.*/tmp/\([^/[:space:]'"'"']*\)\.claim.*|\1|p'
}}

if [[ "$REMOTE_CMD" == *"FENCED_QUIESCENT"* ]] && [[ "$REMOTE_CMD" == *"flock -n 9"* ]]; then
    SLOTS="$(held_slots)"
    CLAIM_UNIT="$(extract_claim_unit "$REMOTE_CMD")"
    CLAIM_DIR="$MOCK_DIR/claims/${{CLAIM_UNIT:-default}}"
    mkdir -p "$CLAIM_DIR"
    exec 9>"$CLAIM_DIR/launch.lock"
    if flock -n 9; then
        : > "$CLAIM_DIR/fenced"
        printf 'FENCE_CLAIM host=%s unit=%s result=FENCED_QUIESCENT held_slots=%s\n' "$HOST" "$CLAIM_UNIT" "$SLOTS" >> "$MOCK_DIR/stop_events.log"
        echo "FENCED_QUIESCENT"
    else
        printf 'FENCE_CLAIM host=%s unit=%s result=LAUNCHER_ALIVE held_slots=%s\n' "$HOST" "$CLAIM_UNIT" "$SLOTS" >> "$MOCK_DIR/stop_events.log"
        echo "LAUNCHER_ALIVE"
    fi
    exit 0
fi

if [[ "$REMOTE_CMD" == *"systemctl --user stop "* ]]; then
    SLOTS="$(held_slots)"
    printf 'STOP_CALLED host=%s held_slots=%s\n' "$HOST" "$SLOTS" >> "$MOCK_DIR/stop_events.log"
    if [ -f "$MOCK_DIR/systemd_unavailable" ]; then
        echo "Failed to connect to bus: No medium found" >&2
        exit 1
    fi
    if [ -f "$MOCK_DIR/stop_fail_still_active" ]; then
        echo "Failed to stop remote unit: simulated failure" >&2
        exit 1
    fi
    touch "$MOCK_DIR/remote_stop_requested"
    # Simulate brief graceful remote teardown before transitioning to inactive
    sleep 0.15
    printf 'inactive\n' > "$MOCK_DIR/remote_state"
    SLOTS_AFTER="$(held_slots)"
    printf 'STOP_DONE host=%s held_slots=%s\n' "$HOST" "$SLOTS_AFTER" >> "$MOCK_DIR/stop_events.log"
    exit 0
fi

if [[ "$REMOTE_CMD" == *"systemctl --user show "* ]]; then
    SLOTS="$(held_slots)"
    if [ -f "$MOCK_DIR/systemd_unavailable" ]; then
        printf 'SHOW_ERR host=%s held_slots=%s\n' "$HOST" "$SLOTS" >> "$MOCK_DIR/stop_events.log"
        echo "Failed to connect to bus: No medium found" >&2
        exit 1
    fi
    if [ -f "$MOCK_DIR/systemd_empty_stdout" ]; then
        printf 'SHOW_EMPTY host=%s held_slots=%s\n' "$HOST" "$SLOTS" >> "$MOCK_DIR/stop_events.log"
        exit 0
    fi
    STATE="inactive"
    if [ -f "$MOCK_DIR/remote_state" ]; then
        STATE="$(cat "$MOCK_DIR/remote_state")"
    fi
    printf 'SHOW_STATE host=%s held_slots=%s state=%s\n' "$HOST" "$SLOTS" "$STATE" >> "$MOCK_DIR/stop_events.log"
    if [ "$STATE" = "active" ]; then
        printf 'LoadState=loaded\nActiveState=active\nSubState=running\n'
    elif [ "$STATE" = "failed" ]; then
        printf 'LoadState=loaded\nActiveState=failed\nSubState=failed\n'
    else
        printf 'LoadState=not-found\nActiveState=inactive\nSubState=dead\n'
    fi
    exit 0
fi

if [[ "$REMOTE_CMD" == cat\ * ]]; then
    if [ -f "$MOCK_DIR/remote_exit_code" ]; then
        cat "$MOCK_DIR/remote_exit_code"
        exit 0
    fi
    exit 1
fi

if [[ "$REMOTE_CMD" == *"systemd-run --user "* ]]; then
    if [ -f "$MOCK_DIR/launch_fail_direct" ]; then
        echo "Failed to start remote unit" >&2
        exit 1
    fi
    CLAIM_UNIT="$(extract_claim_unit "$REMOTE_CMD")"
    CLAIM_DIR="$MOCK_DIR/claims/${{CLAIM_UNIT:-default}}"
    mkdir -p "$CLAIM_DIR"

    # Simulate an in-flight TCP/sshd handshake that stalls before reaching remote flock!
    if [ -f "$MOCK_DIR/handshake_delay_gate" ]; then
        printf '%s\n' "$REMOTE_CMD" > "$MOCK_DIR/captured_launch_cmd"
        touch "$MOCK_DIR/handshake_in_flight"
        while [ ! -f "$MOCK_DIR/release_delayed_sshd" ]; do
            sleep 0.05
        done
        exit 255
    fi

    if [[ "$REMOTE_CMD" == *"flock -x 9"* ]]; then
        exec 9>"$CLAIM_DIR/launch.lock"
        flock -x 9 || exit 85
        if [ -f "$CLAIM_DIR/fenced" ]; then
            echo "REMOTE_CLAIM_FENCED host=$HOST"
            exit 85
        fi
    fi

    SLOTS="$(held_slots)"
    printf 'active\n' > "$MOCK_DIR/remote_state"
    printf 'LAUNCH host=%s held_slots=%s\n' "$HOST" "$SLOTS" >> "$MOCK_DIR/launch_events.log"
    echo "REMOTE_MOCK_STARTED host=$HOST held_slots=$SLOTS"
    touch "$MOCK_DIR/remote_running"
    if [ -f "$MOCK_DIR/launch_exit_255" ]; then
        echo "Connection to $HOST closed by remote host." >&2
        exit 255
    fi
    if [ -f "$MOCK_DIR/hold_remote" ]; then
        while [ ! -f "$MOCK_DIR/release_remote" ] && [ ! -f "$MOCK_DIR/remote_stop_requested" ]; do
            sleep 0.05
        done
    fi
    if [ -f "$MOCK_DIR/remote_stop_requested" ]; then
        printf 'inactive\n' > "$MOCK_DIR/remote_state"
        echo "REMOTE_MOCK_STOPPED host=$HOST"
        exit 143
    fi
    RC=0
    if [ -f "$MOCK_DIR/exit_code" ]; then
        RC="$(cat "$MOCK_DIR/exit_code")"
    fi
    printf '%s\n' "$RC" > "$MOCK_DIR/remote_exit_code"
    if [ "$RC" = "0" ]; then
        printf 'inactive\n' > "$MOCK_DIR/remote_state"
    else
        printf 'failed\n' > "$MOCK_DIR/remote_state"
    fi
    echo "REMOTE_MOCK_EXIT code=$RC"
    exit "$RC"
fi

echo "UNEXPECTED_MOCK_SSH: $REMOTE_CMD" >&2
exit 1
"#,
        mock_dir = tmux::shell_quote(&mock_dir.display().to_string()),
        ps_bin = tmux::shell_quote(&bin.display().to_string()),
        ps_root = tmux::shell_quote(&root.display().to_string()),
        res_name = tmux::shell_quote(resource_name),
    );
    std::fs::write(&ssh_path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&ssh_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
    let path_env = format!("{}:{orig_path}", mock_bin.display());
    (mock_dir, path_env)
}

fn query_resource_entry(
    ws: &Workspace,
    conn: &mut rusqlite::Connection,
    name: &str,
) -> peerswarm::resource::ResourceStatusEntry {
    let report = peerswarm::resource::resource_status(ws, conn).unwrap();
    report
        .resources
        .into_iter()
        .find(|r| r.name == name)
        .unwrap_or_else(|| panic!("resource '{name}' not found in status report"))
}

#[test]
fn test_remote_durable_job_exclusive_validation_fails_closed() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    // 1. Library API: --exclusive without --locks fails closed cleanly (remote and local)
    let err_remote = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            name: "bad-excl-remote".into(),
            peer_id: Some("claude".into()),
            host: Some("seed-a".into()),
            item_id: None,
            workdir: None,
            locks: vec![],
            exclusive: true,
            max_run: None,
            brief_path: None,
            notify_master: false,
            sync: false,
            sync_slug: None,
            command: vec!["true".into()],
        },
    )
    .unwrap_err();
    assert!(
        err_remote.to_string().contains("--exclusive requires at least one lock"),
        "unexpected error: {err_remote:#}"
    );

    let err_blank = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            name: "bad-excl-blank".into(),
            peer_id: Some("claude".into()),
            host: Some("seed-a".into()),
            item_id: None,
            workdir: None,
            locks: vec!["  ".into()],
            exclusive: true,
            max_run: None,
            brief_path: None,
            notify_master: false,
            sync: false,
            sync_slug: None,
            command: vec!["true".into()],
        },
    )
    .unwrap_err();
    assert!(
        err_blank.to_string().contains("--exclusive requires at least one lock"),
        "unexpected error: {err_blank:#}"
    );

    // 2. CLI: `peerswarm job run --host seed-a --exclusive -- true` exits non-zero without inserting a job
    let cli_out = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "cli-bad-excl",
            "--host",
            "seed-a",
            "--exclusive",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!cli_out.status.success(), "expected CLI failure when --exclusive lacks --locks");
    let stderr = String::from_utf8_lossy(&cli_out.stderr);
    assert!(
        stderr.contains("--exclusive requires at least one lock"),
        "unexpected stderr: {stderr}"
    );
    let listed = jobs::list_jobs_raw(&conn, true, None, None).unwrap();
    assert!(listed.is_empty(), "failed-closed job must not insert DB rows: {listed:?}");
}

#[test]
fn test_remote_durable_job_acquires_exclusive_lease_blocks_ssh_and_handles_failure() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Hold 1 of 2 counting slots on `seed-a` (capacity=2)
    let holder_ready = root.join("seed-a-holder.json");
    let mut holder = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "seed-a",
            "--owner",
            "agy",
            "--ready-file",
            holder_ready.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&holder_ready, 10);

    // Configure mock SSH to pause inside remote execution until we release it
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    std::fs::write(mock_dir.join("exit_code"), "0").unwrap();

    // 2. Launch an exclusive remote durable job on `seed-a` (with a remote-only workdir!)
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-excl-ok",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--workdir",
            "/nonexistent/remote-only/path",
            "--",
            "bash",
            "-lc",
            "echo REMOTE_OK",
        ])
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "job run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&run_out.stdout),
        String::from_utf8_lossy(&run_out.stderr)
    );
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    assert_eq!(rec.host, "seed-a");
    assert!(!rec.log_path.starts_with("seed-a:"), "locked remote job must stream to local log: {}", rec.log_path);

    // 3. Wait until the remote job's exclusive ticket is visibly queued behind `agy`
    let q_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let entry = query_resource_entry(&ws, &mut conn, "seed-a");
        if entry.queued.iter().any(|q| q.exclusive && q.owner == "claude") {
            break;
        }
        assert!(
            Instant::now() < q_deadline,
            "timed out waiting for exclusive remote job ticket to enqueue: {:?}",
            entry
        );
        thread::sleep(Duration::from_millis(100));
    }

    // Wait while `agy` still holds `seed-a` and prove ZERO SSH calls have been attempted!
    thread::sleep(Duration::from_millis(750));
    assert!(
        !mock_dir.join("ssh_calls.log").exists(),
        "queued remote job MUST NOT invoke SSH before lease grant! log:\n{}",
        std::fs::read_to_string(mock_dir.join("ssh_calls.log")).unwrap_or_default()
    );

    // 4. Release `agy`'s hold -> remote job should now acquire the exclusive lease and invoke SSH
    let _ = holder.kill();
    let _ = holder.wait();

    wait_for_file(&mock_dir.join("remote_running"), 10);

    // While the remote job is running, the exclusive lease (all 2 slots of seed-a) MUST stay held
    let during = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(during.held_slots, 2, "expected exclusive hold of all 2 slots during remote run: {:?}", during);
    assert_eq!(during.holders.len(), 1);
    assert!(during.holders[0].exclusive);
    assert_eq!(during.holders[0].owner, "claude");

    // Re-check after a short dwell to confirm lease is not prematurely released
    thread::sleep(Duration::from_millis(400));
    let still_held = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(still_held.held_slots, 2, "lease must remain held for full remote duration: {:?}", still_held);

    // Live logs must be readable locally without SSH
    let live_logs = jobs::read_job_logs(&ws, &conn, &rec.id.to_string(), 50).unwrap();
    assert!(
        live_logs.contains("REMOTE_MOCK_STARTED host=seed-a held_slots=2"),
        "expected streamed remote start log, got:\n{live_logs}"
    );

    // 5. Let the remote job exit 0 -> verify completion and lease release
    std::fs::write(mock_dir.join("release_remote"), "1").unwrap();
    let (done, timed_out) = jobs::wait_job(&ws, &conn, &rec.id.to_string(), 20).unwrap();
    assert!(!timed_out, "timed out waiting for remote job completion");
    assert_eq!(done.status, "succeeded");
    assert_eq!(done.exit_code, Some(0));

    let after_ok = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(after_ok.held_slots, 0, "lease must be released after remote exit: {:?}", after_ok);
    assert!(after_ok.queued.is_empty());

    let final_logs = jobs::read_job_logs(&ws, &conn, &rec.id.to_string(), 50).unwrap();
    assert!(final_logs.contains("REMOTE_MOCK_EXIT code=0"), "final logs:\n{final_logs}");

    // 6. Failure path: remote non-zero exit releases lease cleanly, records exit code, and alerts peer
    let _ = std::fs::remove_file(mock_dir.join("hold_remote"));
    let _ = std::fs::remove_file(mock_dir.join("release_remote"));
    let _ = std::fs::remove_file(mock_dir.join("remote_running"));
    std::fs::write(mock_dir.join("exit_code"), "17").unwrap();

    let fail_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-excl-fail",
            "--peer",
            "codex",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--notify-master",
            "--",
            "false",
        ])
        .output()
        .unwrap();
    assert!(
        fail_out.status.success(),
        "job run (fail test) launch failed: {}",
        String::from_utf8_lossy(&fail_out.stderr)
    );
    let fail_rec: peerswarm::models::JobRecord = serde_json::from_slice(&fail_out.stdout).unwrap();
    let (done_fail, timed_out_f) = jobs::wait_job(&ws, &conn, &fail_rec.id.to_string(), 20).unwrap();
    assert!(!timed_out_f);
    assert_eq!(done_fail.status, "failed");
    assert_eq!(done_fail.exit_code, Some(17));

    let after_fail = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(after_fail.held_slots, 0, "lease must be released after remote failure: {:?}", after_fail);
    assert!(after_fail.queued.is_empty());

    let codex_inbox = mail::inbox(&conn, "codex", true, 10).unwrap();
    assert!(
        codex_inbox.iter().any(|m| m.kind == "alert" && m.subject.contains("remote-excl-fail")),
        "expected failure alert mail to codex, got: {:?}",
        codex_inbox
    );
    let master_inbox = mail::inbox(&conn, "agy", true, 10).unwrap();
    assert!(
        master_inbox.iter().any(|m| m.kind == "alert" && m.subject.contains("remote-excl-fail")),
        "expected failure alert mail to master, got: {:?}",
        master_inbox
    );
}

#[test]
fn test_remote_durable_job_stop_cleans_remote_before_releasing_lease_and_queued_stop_skips_ssh() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Running remote job cancellation: `peerswarm job stop` MUST invoke remote unit stop and
    //    verify remote termination BEFORE releasing the coordinator lease!
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-stop-running",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "job run failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    let before_stop = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(before_stop.held_slots, 2, "expected exclusive hold before stop: {:?}", before_stop);

    // Stop via CLI (with mock PATH so any SSH calls use mock ssh)
    let stop_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "stop",
            &rec.id.to_string(),
        ])
        .output()
        .unwrap();
    assert!(
        stop_out.status.success(),
        "job stop failed: stdout={} stderr={}",
        String::from_utf8_lossy(&stop_out.stdout),
        String::from_utf8_lossy(&stop_out.stderr)
    );
    let stopped_rec: peerswarm::models::JobRecord = serde_json::from_slice(&stop_out.stdout).unwrap();
    assert_eq!(stopped_rec.status, "stopped");

    // Lease MUST now be released cleanly
    let after_stop = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(after_stop.held_slots, 0, "lease must be released after stop: {:?}", after_stop);
    assert!(after_stop.queued.is_empty());

    // Prove remote stop AND termination verification executed WHILE the exclusive lease (2 slots) was STILL held!
    let stop_log = std::fs::read_to_string(mock_dir.join("stop_events.log"))
        .expect("stop_events.log must exist after stopping running remote job");
    assert!(
        stop_log.contains("STOP_CALLED host=seed-a held_slots=2"),
        "remote `systemctl --user stop` MUST run while coordinator lease is still held! log:\n{stop_log}"
    );
    assert!(
        stop_log.contains("STOP_DONE host=seed-a held_slots=2"),
        "coordinator lease MUST remain held until remote stop returns! log:\n{stop_log}"
    );
    assert!(
        stop_log.contains("SHOW_STATE host=seed-a held_slots=2 state=inactive"),
        "remote exit verification MUST run while coordinator lease is still held! log:\n{stop_log}"
    );

    // Intentional stop must NOT send a spurious failure alert mail
    let claude_inbox = mail::inbox(&conn, "claude", true, 10).unwrap();
    assert!(
        !claude_inbox.iter().any(|m| m.subject.contains("remote-stop-running")),
        "intentional stop must not emit failure alert mail: {:?}",
        claude_inbox
    );

    // 2. Stopping a QUEUED remote job cancels its ticket with ZERO SSH calls
    let _ = std::fs::remove_file(mock_dir.join("ssh_calls.log"));
    let _ = std::fs::remove_file(mock_dir.join("stop_events.log"));
    let _ = std::fs::remove_file(mock_dir.join("remote_stop_requested"));
    let _ = std::fs::remove_file(mock_dir.join("remote_running"));

    let holder_ready = root.join("seed-a-holder2.json");
    let mut holder = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "seed-a",
            "--owner",
            "agy",
            "--ready-file",
            holder_ready.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&holder_ready, 10);

    let q_run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-stop-queued",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(q_run_out.status.success());
    let q_rec: peerswarm::models::JobRecord = serde_json::from_slice(&q_run_out.stdout).unwrap();

    let q_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let entry = query_resource_entry(&ws, &mut conn, "seed-a");
        if entry.queued.iter().any(|q| q.exclusive && q.owner == "claude") {
            break;
        }
        assert!(Instant::now() < q_deadline, "timed out waiting for queued ticket: {:?}", entry);
        thread::sleep(Duration::from_millis(100));
    }

    let q_stop_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "stop",
            &q_rec.id.to_string(),
        ])
        .output()
        .unwrap();
    assert!(q_stop_out.status.success());
    let q_stopped = jobs::get_job(&conn, q_rec.id).unwrap();
    assert_eq!(q_stopped.status, "stopped");

    let after_q_stop = query_resource_entry(&ws, &mut conn, "seed-a");
    assert!(after_q_stop.queued.is_empty(), "queued ticket must be removed on stop: {:?}", after_q_stop);
    assert_eq!(after_q_stop.held_slots, 1, "original holder must stay intact: {:?}", after_q_stop);
    assert!(
        !mock_dir.join("ssh_calls.log").exists(),
        "stopping a queued remote job must make ZERO SSH calls! log:\n{}",
        std::fs::read_to_string(mock_dir.join("ssh_calls.log")).unwrap_or_default()
    );

    let _ = holder.kill();
    let _ = holder.wait();
}

#[test]
fn test_remote_durable_job_max_run_timeout_stops_remote_before_releasing_lease() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-maxrun-to",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--max-run",
            "1",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "job run failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    let (done, timed_out) = jobs::wait_job(&ws, &conn, &rec.id.to_string(), 20).unwrap();
    assert!(!timed_out, "timed out waiting for --max-run timeout");
    assert_eq!(done.status, "failed");
    assert_eq!(done.exit_code, Some(124));

    let after = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(after.held_slots, 0, "lease must be released after --max-run timeout: {:?}", after);
    assert!(after.queued.is_empty());

    let stop_log = std::fs::read_to_string(mock_dir.join("stop_events.log"))
        .expect("stop_events.log must exist after --max-run timeout");
    assert!(
        stop_log.contains("STOP_CALLED host=seed-a held_slots=2"),
        "remote stop must run while exclusive lease is still held on --max-run timeout:\n{stop_log}"
    );
    assert!(
        stop_log.contains("SHOW_STATE host=seed-a held_slots=2 state=inactive"),
        "remote stop verification must run while exclusive lease is still held on --max-run timeout:\n{stop_log}"
    );
}

#[test]
fn test_remote_durable_job_network_partition_keeps_lease_fenced_until_confirmed_ended() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Launch remote job where SSH disconnects (exit 255) right after remote start, then host partitions!
    std::fs::write(mock_dir.join("launch_exit_255"), "1").unwrap();
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-partition",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--max-run",
            "60",
            "--",
            "sleep",
            "60",
        ])
        .output()
        .unwrap();
    assert!(run_out.status.success(), "job run failed: {}", String::from_utf8_lossy(&run_out.stderr));
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    assert_eq!(rec.exec_mode, "remote_supervised");

    // As soon as launch runs, simulate persistent network partition
    wait_for_file(&mock_dir.join("remote_running"), 10);
    std::fs::write(mock_dir.join("partitioned"), "1").unwrap();

    // Wait for supervisor to finish its bounded probes and transition to `reconciling`
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let cur = jobs::get_job(&conn, rec.id).unwrap();
        if cur.remote_phase.as_deref() == Some("reconciling") {
            break;
        }
        assert!(Instant::now() < deadline, "expected job to enter reconciling phase, got: {:?}", cur);
        thread::sleep(Duration::from_millis(150));
    }

    // 2. Verify: job stays non-terminal, ticket stays FENCED with release_by_epoch=NULL, and reaper does NOT release it!
    let reaped = peerswarm::resource::reap_dead_tickets(&mut conn).unwrap();
    assert_eq!(reaped, 0, "reaper must NOT reap durably fenced remote ticket");
    let _ = jobs::refresh_running_jobs(&ws, &conn, false).unwrap();

    let during_part = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(during_part.status, "running", "partitioned remote job must remain non-terminal: {:?}", during_part);
    assert_eq!(during_part.remote_phase.as_deref(), Some("reconciling"));

    let entry = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(entry.held_slots, 2, "fenced exclusive allocation must stay held across partition: {:?}", entry);
    assert_eq!(entry.holders[0].fenced_job_id, Some(rec.id));
    assert!(
        entry.holders[0].release_by_epoch.is_none(),
        "fenced reconciling ticket must clear release_by_epoch so backfill cannot assume a deadline: {:?}",
        entry.holders[0]
    );

    // 3. A competing job requesting `seed-a` MUST be blocked while partitioned!
    let blocked = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "seed-a",
            "--wait",
            "1",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert_eq!(blocked.code(), Some(75), "competing job must stay blocked while remote job is fenced");

    // 4. Heal partition while remote unit is still active -> reconciliation still keeps lease fenced!
    std::fs::remove_file(mock_dir.join("partitioned")).unwrap();
    let (still_running, timed_out) = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &rec.id.to_string(),
            "--timeout",
            "1",
        ])
        .output()
        .map(|o| (jobs::get_job(&conn, rec.id).unwrap(), o.status.code() == Some(124)))
        .unwrap();
    assert!(timed_out, "wait_job must respect strict timeout while remote unit is still active");
    assert_eq!(still_running.status, "running");
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 2);

    // 5. Remote unit finishes -> authoritative ConfirmedEnded unfences & releases the allocation!
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();
    std::fs::write(mock_dir.join("remote_exit_code"), "0\n").unwrap();
    let wait_ok = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &rec.id.to_string(),
            "--timeout",
            "10",
        ])
        .output()
        .unwrap();
    assert!(
        wait_ok.status.success(),
        "reconciliation wait should succeed after remote ConfirmedEnded: stdout={} stderr={}",
        String::from_utf8_lossy(&wait_ok.stdout),
        String::from_utf8_lossy(&wait_ok.stderr)
    );
    let final_rec = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(final_rec.status, "succeeded");
    assert_eq!(final_rec.exit_code, Some(0));
    assert_eq!(final_rec.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // Competing job can now acquire `seed-a`
    let unblocked = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "seed-a",
            "--wait",
            "2",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert!(unblocked.success());
}

#[test]
fn test_remote_durable_job_failed_stop_and_unavailable_systemd_keep_lease_fenced() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Failed / timed-out remote stop: `job stop` MUST fail, keep job non-terminal & lease fenced!
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    std::fs::write(mock_dir.join("stop_fail_still_active"), "1").unwrap();

    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_STOP_GRACE_SECS", "2")
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-stop-fail",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(run_out.status.success());
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    let stop_fail = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_STOP_GRACE_SECS", "2")
        .args(["--root", root.to_str().unwrap(), "job", "stop", &rec.id.to_string()])
        .output()
        .unwrap();
    assert!(
        !stop_fail.status.success(),
        "job stop MUST propagate failure when remote termination is not confirmed! stdout={}",
        String::from_utf8_lossy(&stop_fail.stdout)
    );
    let stderr = String::from_utf8_lossy(&stop_fail.stderr);
    assert!(stderr.contains("remains fenced"), "expected fenced warning in stderr, got: {stderr}");

    let still = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(still.status, "running", "unresolved stop must keep job non-terminal: {:?}", still);
    assert_eq!(still.remote_phase.as_deref(), Some("reconciling"));
    assert!(still.cancel_requested);

    let _ = peerswarm::resource::reap_dead_tickets(&mut conn).unwrap();
    let fenced_entry = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(fenced_entry.held_slots, 2, "lease MUST stay fenced after failed stop: {:?}", fenced_entry);

    // Clear failure -> retry `job stop` now confirms remote termination & unfences!
    std::fs::remove_file(mock_dir.join("stop_fail_still_active")).unwrap();
    let stop_ok = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_STOP_GRACE_SECS", "5")
        .args(["--root", root.to_str().unwrap(), "--json", "job", "stop", &rec.id.to_string()])
        .output()
        .unwrap();
    assert!(
        stop_ok.status.success(),
        "retry job stop should succeed: stderr={}",
        String::from_utf8_lossy(&stop_ok.stderr)
    );
    let stopped: peerswarm::models::JobRecord = serde_json::from_slice(&stop_ok.stdout).unwrap();
    assert_eq!(stopped.status, "stopped");
    assert_eq!(stopped.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 2. Idempotent stop: stopping an already-completed job MUST NOT relabel it to `stopped`!
    let _ = std::fs::remove_file(mock_dir.join("hold_remote"));
    let _ = std::fs::remove_file(mock_dir.join("remote_stop_requested"));
    let _ = std::fs::remove_file(mock_dir.join("remote_running"));
    std::fs::write(mock_dir.join("exit_code"), "0").unwrap();

    let ok_run = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-idemp-ok",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(ok_run.status.success());
    let ok_rec: peerswarm::models::JobRecord = serde_json::from_slice(&ok_run.stdout).unwrap();
    let (ok_done, to) = jobs::wait_job(&ws, &conn, &ok_rec.id.to_string(), 15).unwrap();
    assert!(!to);
    assert_eq!(ok_done.status, "succeeded");
    let after_idemp_stop = jobs::stop_job(&ws, &conn, &ok_rec.id.to_string()).unwrap();
    assert_eq!(
        after_idemp_stop.status, "succeeded",
        "stop_job MUST preserve historical 'succeeded' status!"
    );

    // 3. Unavailable remote systemd manager (both non-zero exit AND empty stdout exit 0) -> Unknown, stays fenced!
    for (idx, flag_file) in ["systemd_unavailable", "systemd_empty_stdout"].iter().enumerate() {
        let _ = std::fs::remove_file(mock_dir.join("remote_running"));
        let _ = std::fs::remove_file(mock_dir.join("remote_stop_requested"));
        std::fs::write(mock_dir.join(flag_file), "1").unwrap();
        let name = format!("remote-sysd-unavail-{idx}");

        let u_out = Command::new(&bin)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "--json",
                "job",
                "run",
                "--name",
                &name,
                "--peer",
                "claude",
                "--host",
                "seed-a",
                "--locks",
                "seed-a",
                "--exclusive",
                "--",
                "true",
            ])
            .output()
            .unwrap();
        assert!(u_out.status.success());
        let u_rec: peerswarm::models::JobRecord = serde_json::from_slice(&u_out.stdout).unwrap();

        let dl = Instant::now() + Duration::from_secs(10);
        loop {
            let cur = jobs::get_job(&conn, u_rec.id).unwrap();
            if cur.remote_phase.as_deref() == Some("reconciling") {
                break;
            }
            assert!(Instant::now() < dl, "expected reconciling under {flag_file}, got: {:?}", cur);
            thread::sleep(Duration::from_millis(100));
        }

        // Must remain non-terminal & fenced even though systemctl exited 0 with empty stdout or exited 1!
        let cur = jobs::get_job(&conn, u_rec.id).unwrap();
        assert_eq!(cur.status, "running", "unavailable systemd ({flag_file}) must NOT confirm ended");
        assert_eq!(
            query_resource_entry(&ws, &mut conn, "seed-a").held_slots,
            2,
            "unavailable systemd ({flag_file}) must keep lease fenced"
        );

        // Restore systemd -> reconciliation now confirms ended and releases lease!
        std::fs::remove_file(mock_dir.join(flag_file)).unwrap();
        let wait_heal = Command::new(&bin)
            .env("PATH", &mock_path)
            .args(["--root", root.to_str().unwrap(), "job", "wait", &u_rec.id.to_string(), "--timeout", "10"])
            .output()
            .unwrap();
        assert!(wait_heal.status.success());
        assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);
    }
}

#[test]
fn test_remote_durable_job_supervisor_sigkill_preserves_fence_through_reap_and_reconciles() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-sigkill-sup",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--max-run",
            "60",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(run_out.status.success());
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    let before = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(before.held_slots, 2);
    assert_eq!(before.holders[0].fenced_job_id, Some(rec.id));
    assert!(
        before.holders[0].release_by_epoch.is_none(),
        "remote_supervised --no-backfill lease must never advertise release_by_epoch: {:?}",
        before.holders[0]
    );

    // Simulate sudden coordinator crash / SIGKILL of the local supervisor unit (isolated `peerswarm-demo-*` unit!)
    let _ = Command::new("systemctl")
        .args(["--user", "kill", "-s", "KILL", &rec.unit_name])
        .status();
    if let Some(pid) = rec.pid {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
            libc::kill(pid as i32, libc::SIGKILL);
        }
    }
    let holder_pid = before.holders[0].pid;
    let dead_dl = Instant::now() + Duration::from_secs(10);
    while Instant::now() < dead_dl && peerswarm::proc_util::is_process_alive(holder_pid, 0) {
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        !peerswarm::proc_util::is_process_alive(holder_pid, 0),
        "expected local resource holder PID {holder_pid} to be dead after SIGKILL"
    );

    // Run collector sequence: reap_dead_tickets() followed by refresh_running_jobs(..., false)
    let reaped = peerswarm::resource::reap_dead_tickets(&mut conn).unwrap();
    assert_eq!(reaped, 0, "fenced remote ticket MUST survive dead-PID reaping!");
    let updated = jobs::refresh_running_jobs(&ws, &conn, false).unwrap();
    assert_eq!(updated, 0, "dead local supervisor MUST NOT falsely complete fenced remote job!");

    let after_kill_job = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(after_kill_job.status, "running");
    assert_eq!(after_kill_job.remote_phase.as_deref(), Some("reconciling"));

    let after_kill_res = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(after_kill_res.held_slots, 2, "fenced slots must remain reserved after supervisor SIGKILL");
    assert!(
        after_kill_res.holders[0].release_by_epoch.is_none(),
        "dead-PID fenced ticket must clear release_by_epoch: {:?}",
        after_kill_res.holders[0]
    );

    // Competing job is STILL blocked!
    let blocked = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "seed-a", "--wait", "1", "--", "true"])
        .status()
        .unwrap();
    assert_eq!(blocked.code(), Some(75));

    // Remote unit finishes -> authoritative remote reconciliation unfences & marks succeeded!
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();
    std::fs::write(mock_dir.join("remote_exit_code"), "0\n").unwrap();
    let wait_done = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &rec.id.to_string(), "--timeout", "10"])
        .output()
        .unwrap();
    assert!(wait_done.status.success());

    let reconciled = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(reconciled.status, "succeeded");
    assert_eq!(reconciled.exit_code, Some(0));
    assert_eq!(reconciled.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);
}

#[test]
fn test_remote_exec_ticket_validation_concurrent_cancel_state_dir_legacy_and_local_lock_stop() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Direct `_remote-exec` invocation without a valid held ancestor ticket MUST fail closed with zero SSH!
    let bad_direct = Command::new(&bin)
        .env("PATH", &mock_path)
        .env_remove("PEERSWARM_RESOURCE_TICKET")
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "_remote-exec",
            "--job-id",
            "999",
            "--host",
            "seed-a",
            "--unit",
            "peerswarm-demo-forged",
            "--workdir",
            ".",
            "--expected-db",
            ws.db_path.to_str().unwrap(),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!bad_direct.status.success(), "_remote-exec must fail closed without valid held ticket");
    assert!(!mock_dir.join("ssh_calls.log").exists(), "rejected _remote-exec must make zero SSH calls");

    // 2. Deterministic concurrent grant-vs-cancel race: `cancel_requested=1` committed BEFORE `_remote-exec`
    //    runs inside a real `resource exec` grant -> MUST abort with ZERO SSH calls and release ticket!
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested)
         VALUES ('race-cancel', 'peerswarm-demo-race-cancel.service', 'seed-a', 'claude', '.', '[\"seed-a\"]', 'true',
                 'data/race.log', 'data/race.exit', 'running', 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'queued', 1)",
        [],
    )
    .unwrap();
    let race_job_id = conn.last_insert_rowid();

    let race_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "seed-a",
            "--exclusive",
            "--",
            bin.to_str().unwrap(),
            "--root",
            root.to_str().unwrap(),
            "job",
            "_remote-exec",
            "--job-id",
            &race_job_id.to_string(),
            "--host",
            "seed-a",
            "--unit",
            "peerswarm-demo-race-cancel",
            "--workdir",
            ".",
            "--expected-db",
            ws.db_path.to_str().unwrap(),
            "--exclusive",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert_eq!(race_out.status.code(), Some(143));
    assert!(
        !mock_dir.join("ssh_calls.log").exists(),
        "canceled-at-grant _remote-exec MUST make ZERO SSH calls!"
    );
    let race_rec = jobs::get_job(&conn, race_job_id).unwrap();
    assert_eq!(race_rec.status, "stopped");
    assert_eq!(race_rec.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 3. `PEERSWARM_STATE_DIR` override propagation + DB identity mismatch rejection!
    let custom_state = root.join("alt-state");
    let init_alt = Command::new(&bin)
        .env("PEERSWARM_STATE_DIR", &custom_state)
        .args(["--root", root.to_str().unwrap(), "init", "--skip-worktrees"])
        .status()
        .unwrap();
    assert!(init_alt.success());

    let alt_run = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_STATE_DIR", &custom_state)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-alt-state",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        alt_run.status.success(),
        "job run with PEERSWARM_STATE_DIR failed: {}",
        String::from_utf8_lossy(&alt_run.stderr)
    );
    let alt_rec: peerswarm::models::JobRecord = serde_json::from_slice(&alt_run.stdout).unwrap();
    let alt_wait = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_STATE_DIR", &custom_state)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &alt_rec.id.to_string(), "--timeout", "15"])
        .output()
        .unwrap();
    assert!(
        alt_wait.status.success(),
        "job wait with PEERSWARM_STATE_DIR failed: stdout={} stderr={}",
        String::from_utf8_lossy(&alt_wait.stdout),
        String::from_utf8_lossy(&alt_wait.stderr)
    );
    // Default DB must NOT have this job; custom-state DB MUST have it as succeeded!
    let alt_conn = peerswarm::db::open_db(&custom_state.join("work/peerswarm.db")).unwrap();
    let alt_done = jobs::get_job(&alt_conn, alt_rec.id).unwrap();
    assert_eq!(alt_done.status, "succeeded");
    assert_eq!(alt_done.exit_code, Some(0));

    // Mismatched --expected-db must fail closed
    let bad_db = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "_remote-exec",
            "--job-id",
            "1",
            "--host",
            "seed-a",
            "--unit",
            "peerswarm-demo-mismatch",
            "--workdir",
            ".",
            "--expected-db",
            custom_state.join("work/peerswarm.db").to_str().unwrap(),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!bad_db.status.success());
    assert!(
        String::from_utf8_lossy(&bad_db.stderr).contains("coordinator DB identity mismatch"),
        "expected DB mismatch error, got: {}",
        String::from_utf8_lossy(&bad_db.stderr)
    );

    // 4. Unlocked `remote_direct` launch-error handling & legacy pre-R2 row classification
    std::fs::write(mock_dir.join("launch_fail_direct"), "1").unwrap();
    let direct_fail = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "direct-launch-fail",
            "--host",
            "seed-a",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!direct_fail.status.success());
    let direct_rec = jobs::resolve_job(&conn, "direct-launch-fail").unwrap();
    assert_eq!(direct_rec.exec_mode, "remote_direct");
    assert_eq!(direct_rec.status, "failed");
    assert_eq!(direct_rec.exit_code, Some(1));
    assert!(direct_rec.log_path.starts_with("seed-a:/tmp/"));
    assert!(direct_rec.exit_file.starts_with("seed-a:/tmp/"));
    std::fs::remove_file(mock_dir.join("launch_fail_direct")).unwrap();

    // Legacy pre-R2 row (`exec_mode = ''` with non-empty `locks_json`) MUST classify as `remote_direct`
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, notify_master, started_at, last_checked_at, exec_mode)
         VALUES ('legacy-remote', 'peerswarm-demo-legacy.service', 'seed-a', 'codex', '.', '[\"seed-a\"]', 'true',
                 'seed-a:/tmp/legacy.log', 'seed-a:/tmp/legacy.exit', 'running', 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z', '')",
        [],
    )
    .unwrap();
    let legacy_rec = jobs::resolve_job(&conn, "legacy-remote").unwrap();
    assert_eq!(jobs::effective_exec_mode(&legacy_rec), "remote_direct");

    // 5. Local locked-job cancellation regression (preserves lease release + local logs)
    let local_started = root.join("local-locked-started");
    let local_run = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "local-locked-stop",
            "--peer",
            "codex",
            "--locks",
            "build",
            "--exclusive",
            "--",
            "bash",
            "-lc",
            &format!(
                "echo LOCAL_LOCKED_STARTED; touch {}; sleep 300",
                tmux::shell_quote(&local_started.display().to_string())
            ),
        ])
        .output()
        .unwrap();
    assert!(local_run.status.success());
    let local_rec: peerswarm::models::JobRecord = serde_json::from_slice(&local_run.stdout).unwrap();
    assert_eq!(local_rec.exec_mode, "local");

    wait_for_file(&local_started, 10);
    assert_eq!(query_resource_entry(&ws, &mut conn, "build").held_slots, 2);

    let local_stop = jobs::stop_job(&ws, &conn, &local_rec.id.to_string()).unwrap();
    assert_eq!(local_stop.status, "stopped");
    assert_eq!(query_resource_entry(&ws, &mut conn, "build").held_slots, 0);
    let local_logs = jobs::read_job_logs(&ws, &conn, &local_rec.id.to_string(), 50).unwrap();
    assert!(local_logs.contains("LOCAL_LOCKED_STARTED"), "local logs:\n{local_logs}");
}

#[test]
fn test_remote_durable_job_quiescence_guards_alive_stopping_dispatching_and_atomic_completion() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Live supervisor in `stopping` phase MUST NOT be reconciled or unfenced even if remote shows inactive!
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-live-guard",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(run_out.status.success());
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    // Artificially set remote_phase='stopping' AND remote_state='inactive' while local supervisor is STILL ALIVE
    conn.execute(
        "UPDATE jobs SET remote_phase = 'stopping' WHERE id = ?1",
        rusqlite::params![rec.id],
    )
    .unwrap();
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();

    // Neither refresh_single_job nor reconcile_fenced_remote_jobs may release the fence while local supervisor is alive!
    let changed1 = jobs::refresh_single_job(&ws, &conn, rec.id, true, Some(Instant::now() + Duration::from_secs(3))).unwrap();
    assert!(!changed1, "must NOT reconcile while local supervisor is alive");
    let changed2 = jobs::reconcile_fenced_remote_jobs(&ws, &conn, Duration::from_secs(3)).unwrap();
    assert_eq!(changed2, 0, "collector reconciliation must skip jobs with live local supervisor");
    assert_eq!(jobs::get_job(&conn, rec.id).unwrap().status, "running");
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 2);

    // Cleanly stop this job before next subtest
    let stop_ok = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "stop", &rec.id.to_string()])
        .output()
        .unwrap();
    assert!(stop_ok.status.success());
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 2. REAL injected mid-handshake SIGKILL during in-flight launch + deterministic `flock + fenced`
    //    claim protocol + `_finish` preserves `'dispatching'` + `LAUNCHER_ALIVE` blocks release!
    let _ = std::fs::remove_file(mock_dir.join("hold_remote"));
    let _ = std::fs::remove_file(mock_dir.join("remote_stop_requested"));
    let _ = std::fs::remove_file(mock_dir.join("remote_running"));
    let _ = std::fs::remove_file(mock_dir.join("remote_state"));
    let _ = std::fs::remove_file(mock_dir.join("remote_exit_code"));
    std::fs::write(mock_dir.join("handshake_delay_gate"), "1").unwrap();

    let hs_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-mid-handshake",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(hs_out.status.success());
    let hs_rec: peerswarm::models::JobRecord = serde_json::from_slice(&hs_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("handshake_in_flight"), 10);

    // Must remain in `dispatching` (NOT prematurely advanced to `running`) while fenced!
    let mid_rec = jobs::get_job(&conn, hs_rec.id).unwrap();
    assert_eq!(
        mid_rec.remote_phase.as_deref(),
        Some("dispatching"),
        "in-flight launch must stay in `dispatching` phase: {:?}",
        mid_rec
    );
    let mid_res = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(mid_res.held_slots, 2);
    let holder_pid = mid_res.holders[0].pid;

    // SIGKILL local supervisor mid-handshake (while simulated remote sshd exec is still in flight!)
    let _ = Command::new("systemctl")
        .args(["--user", "kill", "-s", "KILL", &hs_rec.unit_name])
        .status();
    if let Some(pid) = mid_rec.pid {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
            libc::kill(pid as i32, libc::SIGKILL);
        }
    }
    let dead_dl = Instant::now() + Duration::from_secs(10);
    while Instant::now() < dead_dl && peerswarm::proc_util::is_process_alive(holder_pid, 0) {
        thread::sleep(Duration::from_millis(50));
    }

    // Regression: `_finish` (`mark_job_finished`) MUST keep the job non-terminal & fenced!
    let after_finish = jobs::mark_job_finished(&ws, &conn, hs_rec.id, 137).unwrap();
    assert_eq!(after_finish.status, "running");
    assert_eq!(after_finish.remote_phase.as_deref(), Some("reconciling"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 2);

    // Reconciler runs `flock -n 9`, creates `fenced` (`FENCED_QUIESCENT`), confirms `not-found`,
    // and releases the coordinator lease cleanly!
    let probe_hs = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe_hs.status.success());
    let hs_done = jobs::get_job(&conn, hs_rec.id).unwrap();
    assert_eq!(hs_done.status, "failed");
    assert_eq!(hs_done.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // NOW replay the exact delayed launch command arriving late on the remote host:
    // it acquires `flock -x 9`, sees `fenced`, and exits 85 WITHOUT ever starting `systemd-run`!
    let _ = std::fs::remove_file(mock_dir.join("handshake_delay_gate"));
    let _ = std::fs::remove_file(mock_dir.join("handshake_in_flight"));
    let captured_cmd = std::fs::read_to_string(mock_dir.join("captured_launch_cmd")).unwrap();
    let late_out = Command::new(mock_dir.join("bin/ssh"))
        .args(["-n", "seed-a", captured_cmd.trim()])
        .output()
        .unwrap();
    assert_eq!(
        late_out.status.code(),
        Some(85),
        "delayed sshd launch MUST exit 85 (blocked by remote flock+fenced claim)! stdout={} stderr={}",
        String::from_utf8_lossy(&late_out.stdout),
        String::from_utf8_lossy(&late_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&late_out.stdout).contains("REMOTE_CLAIM_FENCED"),
        "expected REMOTE_CLAIM_FENCED, got: {}",
        String::from_utf8_lossy(&late_out.stdout)
    );
    assert!(
        !mock_dir.join("remote_running").exists(),
        "delayed launch MUST NOT start remote unit after claim was fenced!"
    );

    // 2b. `LAUNCHER_ALIVE`: while a remote launcher holds real `flock -x 9` on launch.lock AND
    //     `systemctl --user show` returns `not-found`, reconciler MUST keep the lease fenced!
    let mut dead_child = Command::new("true").spawn().unwrap();
    let dead_pid = dead_child.id() as i64;
    let _ = dead_child.wait();
    let unit_base_la = "peerswarm-demo-launcher-alive";
    let claim_dir_la = mock_dir.join("claims").join(unit_base_la);
    std::fs::create_dir_all(&claim_dir_la).unwrap();
    let lock_file_la = claim_dir_la.join("launch.lock");
    let lock_ready_la = claim_dir_la.join("lock_held");
    let lock_release_la = claim_dir_la.join("lock_release");

    // Hold REAL kernel `flock -x 9` in a helper child process while remote_state is `inactive` (`not-found`)
    let mut flock_holder = Command::new("bash")
        .args([
            "-c",
            &format!(
                "exec 9>{}; flock -x 9; touch {}; while [ ! -f {} ]; do sleep 0.05; done",
                tmux::shell_quote(&lock_file_la.display().to_string()),
                tmux::shell_quote(&lock_ready_la.display().to_string()),
                tmux::shell_quote(&lock_release_la.display().to_string()),
            ),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&lock_ready_la, 5);
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();

    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, pid, pid_start_ticks, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested)
         VALUES ('launcher-alive', ?1, 'seed-a', 'claude', '.', '[\"seed-a\"]', 'sleep 60',
                 'data/la.log', 'data/la.exit', 'running', ?2, 1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'dispatching', 0, 0)",
        rusqlite::params![format!("{unit_base_la}.service"), dead_pid],
    )
    .unwrap();
    let la_job_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets
            (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"seed-a\"]', 1, 0, 'held', ?1, 1, 'claude', 'la', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
        rusqlite::params![dead_pid, la_job_id],
    )
    .unwrap();
    let la_ticket_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'seed-a', 0), (?1, 'seed-a', 1)",
        rusqlite::params![la_ticket_seq],
    )
    .unwrap();
    conn.execute(
        "UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2",
        rusqlite::params![la_ticket_seq, la_job_id],
    )
    .unwrap();

    let probe_la = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe_la.status.success());
    // Lease MUST remain fenced because remote `flock -n 9` returned `LAUNCHER_ALIVE`!
    assert_eq!(jobs::get_job(&conn, la_job_id).unwrap().status, "running");
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 2);

    // Release remote flock -> reconciliation now fences claim (`FENCED_QUIESCENT`) & releases lease!
    std::fs::write(&lock_release_la, "1").unwrap();
    let _ = flock_holder.wait();
    std::fs::write(mock_dir.join("remote_exit_code"), "0\n").unwrap();
    let probe_la_done = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe_la_done.status.success());
    let la_done = jobs::get_job(&conn, la_job_id).unwrap();
    assert_eq!(la_done.status, "succeeded");
    assert_eq!(la_done.exit_code, Some(0));
    assert_eq!(la_done.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 3. Atomic terminal outcome publication: hammering refresh_running_jobs concurrently during
    //    normal exit 0 must NEVER race `remote_phase='terminal'` into `failed (1)`!
    std::fs::write(mock_dir.join("exit_code"), "0").unwrap();
    let ws_clone = Workspace::discover(Some(&root)).unwrap();
    let stop_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sf_bg = stop_flag.clone();
    let refresher = thread::spawn(move || {
        let bg_conn = open_workspace_db(&ws_clone).unwrap();
        while !sf_bg.load(std::sync::atomic::Ordering::SeqCst) {
            let _ = jobs::refresh_running_jobs(&ws_clone, &bg_conn, false);
            thread::sleep(Duration::from_millis(10));
        }
    });

    for i in 0..3 {
        let out = Command::new(&bin)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "--json",
                "job",
                "run",
                "--name",
                &format!("remote-atomic-ok-{i}"),
                "--peer",
                "claude",
                "--host",
                "seed-a",
                "--locks",
                "seed-a",
                "--",
                "true",
            ])
            .output()
            .unwrap();
        assert!(out.status.success());
        let r: peerswarm::models::JobRecord = serde_json::from_slice(&out.stdout).unwrap();
        let (done, to) = jobs::wait_job(&ws, &conn, &r.id.to_string(), 15).unwrap();
        assert!(!to);
        assert_eq!(
            done.status, "succeeded",
            "atomic terminal publication must never race normal exit 0 into failed: {:?}",
            done
        );
        assert_eq!(done.exit_code, Some(0));
    }
    stop_flag.store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = refresher.join();
}

#[test]
fn test_remote_durable_job_collector_auto_recovery_timeout_intent_backfill_and_startup_recovery() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. Timeout-driven termination intent preserved across supervisor loss + automatic collector recovery!
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    std::fs::write(mock_dir.join("stop_fail_still_active"), "1").unwrap();

    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_STOP_GRACE_SECS", "2")
        .env("PEERSWARM_DISPATCH_QUIESCENCE_MS", "100")
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-timeout-durable",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--max-run",
            "1",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(run_out.status.success());
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    // Wait for --max-run 1 to fire, fail remote stop (because stop_fail_still_active is set),
    // persist terminate_requested=1, transition to reconciling, and exit local supervisor!
    let dl = Instant::now() + Duration::from_secs(15);
    loop {
        let cur = jobs::get_job(&conn, rec.id).unwrap();
        if cur.remote_phase.as_deref() == Some("reconciling") && cur.terminate_requested {
            // Also wait for local supervisor PID to finish exiting
            if cur.pid.map(|p| !peerswarm::proc_util::is_process_alive(p, 0)).unwrap_or(true) {
                break;
            }
        }
        assert!(
            Instant::now() < dl,
            "expected reconciling + terminate_requested=true after failed max-run stop, got: {:?}",
            cur
        );
        thread::sleep(Duration::from_millis(100));
    }

    let fenced_after_to = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(fenced_after_to.status, "running");
    assert!(fenced_after_to.terminate_requested, "timeout termination intent must be durable in SQLite");
    assert!(!fenced_after_to.cancel_requested, "timeout must stay distinct from operator cancel");
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 2);

    // Clear stop failure & stop_events.log -> run automatic collector recovery (via mock PATH)
    // Wait: collector recovery runs inside `server::collect_once` which invokes `reconcile_fenced_remote_jobs`!
    // Clear stop_fail_still_active and invoke `reconcile_fenced_remote_jobs` via a child with mock PATH
    // OR invoke `list --probe-remotes` / direct `reconcile_fenced_remote_jobs`.
    // Let's test `reconcile_fenced_remote_jobs` directly by running `peerswarm job list --probe-remotes`
    // AND ALSO directly testing `reconcile_fenced_remote_jobs` in a separate sub-step with a helper!
    std::fs::remove_file(mock_dir.join("stop_fail_still_active")).unwrap();
    let _ = std::fs::remove_file(mock_dir.join("stop_events.log"));

    // Run `peerswarm --root <root> job list --probe-remotes` (Wait: to specifically test
    // `reconcile_fenced_remote_jobs`, call it via PATH-scoped process or verify via `server::collect_once`!).
    // Note: setting PATH only in this test via subprocess guarantees thread safety, AND we can test
    // `reconcile_fenced_remote_jobs` directly using a temp PATH or calling `jobs::reconcile_fenced_remote_jobs`
    // after verifying our mock `ssh` works! Let's verify via `peerswarm --root <root> job wait <id> --timeout 10`
    // which exercises `reconcile_fenced_remote_job` with `terminate_requested=true`:
    let recov = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_DISPATCH_QUIESCENCE_MS", "100")
        .args(["--root", root.to_str().unwrap(), "job", "wait", &rec.id.to_string(), "--timeout", "10"])
        .output()
        .unwrap();
    assert_eq!(recov.status.code(), Some(124), "recovered max-run timeout job should exit 124");
    let stop_log = std::fs::read_to_string(mock_dir.join("stop_events.log")).unwrap_or_default();
    assert!(
        stop_log.contains("STOP_CALLED host=seed-a held_slots=2"),
        "reconciliation MUST actively issue remote stop when terminate_requested=1! log:\n{stop_log}"
    );
    let recov_job = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(recov_job.status, "failed");
    assert_eq!(recov_job.exit_code, Some(124));
    assert_eq!(recov_job.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 2. Backfill safety:
    //    (a) A `remote_supervised` job with `--max-run 10` MUST NOT backfill ahead of an older
    //        exclusive queued ticket on `seed-a` even though 1 counting slot is physically free!
    let _ = std::fs::remove_file(mock_dir.join("ssh_calls.log"));
    let _ = std::fs::remove_file(mock_dir.join("remote_stop_requested"));
    let _ = std::fs::remove_file(mock_dir.join("remote_running"));
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();

    // Hold slot 0 on `seed-a` (cap=2) with a bounded `--max-run 60` holder
    let h1_ready = root.join("bf-h1.json");
    let mut h1 = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "seed-a",
            "--max-run",
            "60",
            "--owner",
            "agy",
            "--ready-file",
            h1_ready.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&h1_ready, 10);

    // Queue an older exclusive waiter on `seed-a` (blocked by h1, waits for all 2 slots)
    let mut older_excl = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "seed-a",
            "--exclusive",
            "--owner",
            "codex",
            "--ready-file",
            root.join("bf-older.json").to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    let q_dl = Instant::now() + Duration::from_secs(10);
    loop {
        if query_resource_entry(&ws, &mut conn, "seed-a")
            .queued
            .iter()
            .any(|q| q.exclusive && q.owner == "codex")
        {
            break;
        }
        assert!(Instant::now() < q_dl);
        thread::sleep(Duration::from_millis(50));
    }

    // Launch a non-exclusive `remote_supervised` job with `--max-run 10`:
    // Even though slot 1 is physically free AND h1 has max-run 60, `--no-backfill` MUST prevent
    // this remote job from backfilling ahead of `codex`!
    let bf_run = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-no-bf",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--max-run",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(bf_run.status.success());
    let bf_rec: peerswarm::models::JobRecord = serde_json::from_slice(&bf_run.stdout).unwrap();

    let q_dl2 = Instant::now() + Duration::from_secs(10);
    loop {
        if query_resource_entry(&ws, &mut conn, "seed-a")
            .queued
            .iter()
            .any(|q| q.owner == "claude")
        {
            break;
        }
        assert!(Instant::now() < q_dl2);
        thread::sleep(Duration::from_millis(50));
    }
    thread::sleep(Duration::from_millis(600));
    assert!(
        !mock_dir.join("ssh_calls.log").exists(),
        "remote_supervised job MUST NOT backfill ahead of older queued exclusive ticket!"
    );

    // Stop the queued remote job cleanly (zero SSH) and release h1 + older_excl
    let bf_stop = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "stop", &bf_rec.id.to_string()])
        .output()
        .unwrap();
    assert!(bf_stop.status.success());
    let _ = older_excl.kill();
    let _ = older_excl.wait();
    let _ = h1.kill();
    let _ = h1.wait();
    let _ = peerswarm::resource::reap_dead_tickets(&mut conn).unwrap();

    // (b) While a non-exclusive `remote_supervised` job with `--max-run 60` holds slot 0 on `seed-a`,
    //     it advertises `release_by_epoch = None`, so a newer bounded local job (`--max-run 5`)
    //     MUST NOT backfill ahead of an older queued exclusive ticket waiting on that remote lease!
    let r_hold = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-holds-slot0",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--max-run",
            "60",
            "--",
            "sleep",
            "60",
        ])
        .output()
        .unwrap();
    assert!(r_hold.status.success());
    let r_hold_rec: peerswarm::models::JobRecord = serde_json::from_slice(&r_hold.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);
    let r_entry = query_resource_entry(&ws, &mut conn, "seed-a");
    assert_eq!(r_entry.held_slots, 1);
    assert!(r_entry.holders[0].release_by_epoch.is_none());

    let mut older_excl2 = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "seed-a",
            "--exclusive",
            "--owner",
            "codex",
            "--ready-file",
            root.join("bf-older2.json").to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    let q_dl3 = Instant::now() + Duration::from_secs(10);
    loop {
        if query_resource_entry(&ws, &mut conn, "seed-a")
            .queued
            .iter()
            .any(|q| q.exclusive && q.owner == "codex")
        {
            break;
        }
        assert!(Instant::now() < q_dl3);
        thread::sleep(Duration::from_millis(50));
    }

    // Newer bounded local job MUST NOT backfill past `codex` because remote holder has `release_by_epoch = None`!
    let no_bf_local = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "seed-a",
            "--max-run",
            "5",
            "--wait",
            "1",
            "--",
            "true",
        ])
        .status()
        .unwrap();
    assert_eq!(
        no_bf_local.code(),
        Some(75),
        "bounded local job must NOT backfill past older waiter blocked by remote fenced lease"
    );

    let _ = older_excl2.kill();
    let _ = older_excl2.wait();
    let stop_rh = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "stop", &r_hold_rec.id.to_string()])
        .output()
        .unwrap();
    assert!(stop_rh.status.success());

    // 3. Crashed `starting` launcher recovery -> transitions cleanly to failed/terminal instead of hanging forever!
    let mut dead_launcher = Command::new("true").spawn().unwrap();
    let dead_lpid = dead_launcher.id() as i64;
    let _ = dead_launcher.wait();

    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested,
             launcher_pid, launcher_pid_start_ticks)
         VALUES ('crashed-start', 'peerswarm-demo-crashed-start.service', 'seed-a', 'claude', '.', '[\"seed-a\"]', 'true',
                 'data/cs.log', 'data/cs.exit', 'running', 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'starting', 0, 0, ?1, 1)",
        rusqlite::params![dead_lpid],
    )
    .unwrap();
    let cs_id = conn.last_insert_rowid();
    let recovered_start = jobs::refresh_single_job(&ws, &conn, cs_id, false, Some(Instant::now() + Duration::from_secs(3))).unwrap();
    assert!(recovered_start, "crashed `starting` row must recover to terminal failed");
    let cs_rec = jobs::get_job(&conn, cs_id).unwrap();
    assert_eq!(cs_rec.status, "failed");
    assert_eq!(cs_rec.exit_code, Some(1));
    assert_eq!(cs_rec.remote_phase.as_deref(), Some("terminal"));

    // 4. End-to-end automatic collector recovery (`peerswarm serve` -> `collect_once` ->
    //    `reconcile_fenced_remote_jobs`) releases an orphaned fenced job with ZERO operator CLI calls!
    let mut dead_sup = Command::new("true").spawn().unwrap();
    let dead_spid = dead_sup.id() as i64;
    let _ = dead_sup.wait();
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, pid, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested)
         VALUES ('collector-recov', 'peerswarm-demo-collector-recov.service', 'seed-a', 'claude', '.', '[\"seed-a\"]', 'true',
                 'data/cr.log', 'data/cr.exit', 'running', ?1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'reconciling', 0, 0)",
        rusqlite::params![dead_spid],
    )
    .unwrap();
    let cr_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets
            (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"seed-a\"]', 1, 0, 'held', ?1, 1, 'claude', 'cr', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
        rusqlite::params![dead_spid, cr_id],
    )
    .unwrap();
    let cr_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'seed-a', 0), (?1, 'seed-a', 1)",
        rusqlite::params![cr_seq],
    )
    .unwrap();
    conn.execute(
        "UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2",
        rusqlite::params![cr_seq, cr_id],
    )
    .unwrap();
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();
    std::fs::write(mock_dir.join("remote_exit_code"), "0\n").unwrap();

    // Start real `peerswarm serve` collector with mock PATH and wait for automatic recovery
    let mut serve_child = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--no-usage-probe",
            "--no-auto-failover",
            "--no-watchdog",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let recov_dl = Instant::now() + Duration::from_secs(10);
    loop {
        if jobs::get_job(&conn, cr_id).unwrap().status == "succeeded"
            && query_resource_entry(&ws, &mut conn, "seed-a").held_slots == 0
        {
            break;
        }
        if Instant::now() >= recov_dl {
            let _ = serve_child.kill();
            let _ = serve_child.wait();
            panic!(
                "collector failed to auto-reconcile fenced job #{cr_id}: job={:?} res={:?}",
                jobs::get_job(&conn, cr_id).unwrap(),
                query_resource_entry(&ws, &mut conn, "seed-a")
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    let _ = serve_child.kill();
    let _ = serve_child.wait();
    let cr_done = jobs::get_job(&conn, cr_id).unwrap();
    assert_eq!(cr_done.status, "succeeded");
    assert_eq!(cr_done.exit_code, Some(0));
    assert_eq!(cr_done.remote_phase.as_deref(), Some("terminal"));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);
}

#[test]
fn test_remote_durable_job_pid_reuse_dead_host_starvation_crash_max_run_and_terminal_no_exit() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 1. PID reuse: systemd unit is `NotFound` while `job.pid` belongs to a LIVE UNRELATED process
    //    (our own test PID!) with mismatched `pid_start_ticks` -> MUST reconcile & release cleanly!
    let live_unrelated_pid = std::process::id() as i64;
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, pid, pid_start_ticks, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested)
         VALUES ('pid-reuse', 'peerswarm-demo-pid-reuse.service', 'seed-a', 'claude', '.', '[\"seed-a\"]', 'true',
                 'data/pr.log', 'data/pr.exit', 'running', ?1, 1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'reconciling', 0, 0)",
        rusqlite::params![live_unrelated_pid],
    )
    .unwrap();
    let pr_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets
            (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"seed-a\"]', 1, 0, 'held', ?1, 1, 'claude', 'pr', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
        rusqlite::params![live_unrelated_pid, pr_id],
    )
    .unwrap();
    let pr_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'seed-a', 0), (?1, 'seed-a', 1)",
        rusqlite::params![pr_seq],
    )
    .unwrap();
    conn.execute(
        "UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2",
        rusqlite::params![pr_seq, pr_id],
    )
    .unwrap();
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();
    std::fs::write(mock_dir.join("remote_exit_code"), "0\n").unwrap();

    let pr_probe = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(pr_probe.status.success());
    let pr_done = jobs::get_job(&conn, pr_id).unwrap();
    assert_eq!(pr_done.status, "succeeded", "reused PID with mismatched start_ticks must not block reconciliation: {:?}", pr_done);
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 2. Multi-job collector with 1 hanging/dead host (`seed-b`) + 1 healthy orphan (`seed-a`):
    //    The dead host MUST NOT starve the healthy orphan from reconciling within a single tick!
    let mut dead_sup = Command::new("true").spawn().unwrap();
    let dead_spid = dead_sup.id() as i64;
    let _ = dead_sup.wait();

    // Older orphan on healthy `seed-a`
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, pid, pid_start_ticks, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested)
         VALUES ('healthy-orphan', 'peerswarm-demo-healthy-orphan.service', 'seed-a', 'claude', '.', '[\"seed-a\"]', 'true',
                 'data/ho.log', 'data/ho.exit', 'running', ?1, 1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'reconciling', 0, 0)",
        rusqlite::params![dead_spid],
    )
    .unwrap();
    let ho_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets
            (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"seed-a\"]', 1, 0, 'held', ?1, 1, 'claude', 'ho', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
        rusqlite::params![dead_spid, ho_id],
    )
    .unwrap();
    let ho_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'seed-a', 0), (?1, 'seed-a', 1)",
        rusqlite::params![ho_seq],
    )
    .unwrap();
    conn.execute("UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2", rusqlite::params![ho_seq, ho_id]).unwrap();

    // Two newer orphans on hanging/dead `seed-b`
    for k in 0..2 {
        conn.execute(
            "INSERT INTO jobs
                (name, unit_name, host, peer_id, workdir, locks_json, command,
                 log_path, exit_file, status, pid, pid_start_ticks, notify_master, started_at, last_checked_at,
                 exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested)
             VALUES (?1, ?2, 'seed-b', 'codex', '.', '[\"seed-b\"]', 'sleep 60',
                     'data/dh.log', 'data/dh.exit', 'running', ?3, 1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                     'remote_supervised', NULL, 'reconciling', 0, 0)",
            rusqlite::params![
                format!("dead-host-{k}"),
                format!("peerswarm-demo-dead-host-{k}.service"),
                dead_spid
            ],
        )
        .unwrap();
        let dh_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO resource_tickets
                (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
             VALUES ('[\"seed-b\"]', 0, 0, 'held', ?1, 1, 'codex', 'dh', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
            rusqlite::params![dead_spid, dh_id],
        )
        .unwrap();
        let dh_seq = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'seed-b', ?2)",
            rusqlite::params![dh_seq, k],
        )
        .unwrap();
        conn.execute("UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2", rusqlite::params![dh_seq, dh_id]).unwrap();
    }
    std::fs::write(mock_dir.join("hang_host_seed-b"), "1").unwrap();
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();
    std::fs::write(mock_dir.join("remote_exit_code"), "0\n").unwrap();

    // Run `peerswarm serve` collector: healthy `seed-a` orphan MUST recover within 1 tick despite hanging `seed-b`!
    let mut serve_child = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--no-usage-probe",
            "--no-auto-failover",
            "--no-watchdog",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let recov_dl = Instant::now() + Duration::from_secs(6);
    loop {
        if jobs::get_job(&conn, ho_id).unwrap().status == "succeeded"
            && query_resource_entry(&ws, &mut conn, "seed-a").held_slots == 0
        {
            break;
        }
        if Instant::now() >= recov_dl {
            let _ = serve_child.kill();
            let _ = serve_child.wait();
            panic!(
                "dead host seed-b starved healthy orphan seed-a! ho={:?} res_a={:?}",
                jobs::get_job(&conn, ho_id).unwrap(),
                query_resource_entry(&ws, &mut conn, "seed-a")
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    let _ = serve_child.kill();
    let _ = serve_child.wait();
    // Hanging `seed-b` orphans MUST remain safely fenced!
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-b").held_slots, 2);
    let _ = std::fs::remove_file(mock_dir.join("hang_host_seed-b"));

    // 3. Crash-proof `--max-run` after SIGKILL (`terminate_requested == false`):
    //    Kill local supervisor BEFORE `--max-run 1` fires, wait for `max_run_secs` to elapse,
    //    then reconcile -> MUST actively issue remote `stop` and finalize with exit `124`!
    let _ = std::fs::remove_file(mock_dir.join("remote_stop_requested"));
    let _ = std::fs::remove_file(mock_dir.join("remote_running"));
    let _ = std::fs::remove_file(mock_dir.join("stop_events.log"));
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();

    let mr_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-crash-maxrun",
            "--peer",
            "claude",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--exclusive",
            "--max-run",
            "1",
            "--",
            "sleep",
            "300",
        ])
        .output()
        .unwrap();
    assert!(mr_out.status.success());
    let mr_rec: peerswarm::models::JobRecord = serde_json::from_slice(&mr_out.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    // Immediately SIGKILL local supervisor BEFORE `--max-run 1` fires so `terminate_requested` stays false!
    let mr_res = query_resource_entry(&ws, &mut conn, "seed-a");
    let mr_holder_pid = mr_res.holders[0].pid;
    let _ = Command::new("systemctl")
        .args(["--user", "kill", "-s", "KILL", &mr_rec.unit_name])
        .status();
    if let Some(pid) = jobs::get_job(&conn, mr_rec.id).unwrap().pid {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
            libc::kill(pid as i32, libc::SIGKILL);
        }
    }
    let dl = Instant::now() + Duration::from_secs(5);
    while Instant::now() < dl && peerswarm::proc_util::is_process_alive(mr_holder_pid, 0) {
        thread::sleep(Duration::from_millis(50));
    }
    // Confirm `terminate_requested` is STILL false (supervisor died via SIGKILL, no signal handler ran)
    let mr_pre = jobs::get_job(&conn, mr_rec.id).unwrap();
    assert!(!mr_pre.terminate_requested);
    assert!(!mr_pre.cancel_requested);

    // Wait past `max_run_secs = 1`
    thread::sleep(Duration::from_millis(1200));

    let mr_reconcile = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &mr_rec.id.to_string(), "--timeout", "10"])
        .output()
        .unwrap();
    assert_eq!(
        mr_reconcile.status.code(),
        Some(124),
        "crash-proof max-run reconciliation must actively stop remote unit and exit 124"
    );
    let stop_log = std::fs::read_to_string(mock_dir.join("stop_events.log")).unwrap_or_default();
    assert!(
        stop_log.contains("STOP_CALLED host=seed-a held_slots=2"),
        "reconciliation MUST actively issue remote stop after max_run elapses post-SIGKILL! log:\n{stop_log}"
    );
    let mr_done = jobs::get_job(&conn, mr_rec.id).unwrap();
    assert_eq!(mr_done.status, "failed");
    assert_eq!(mr_done.exit_code, Some(124));
    assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);

    // 4. Nit #1: `remote_phase = 'terminal'` with `status = 'running'` and `exit_code = NULL`
    //    must finalize to `failed (1)` instead of staying `running` forever!
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested)
         VALUES ('term-no-exit', 'peerswarm-demo-term-no-exit.service', 'seed-a', 'claude', '.', '[\"seed-a\"]', 'true',
                 'data/tne.log', 'data/tne.exit', 'running', 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'terminal', 0, 0)",
        [],
    )
    .unwrap();
    let tne_id = conn.last_insert_rowid();
    let changed = jobs::refresh_single_job(&ws, &conn, tne_id, false, Some(Instant::now() + Duration::from_secs(3))).unwrap();
    assert!(changed);
    let tne_done = jobs::get_job(&conn, tne_id).unwrap();
    assert_eq!(tne_done.status, "failed");
    assert_eq!(tne_done.exit_code, Some(1));
}

fn setup_worker_capable_repo_with_host(
    coordinator_host: Option<&str>,
    worker_host: &str,
) -> (TempDir, PathBuf) {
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

    let swarm_block = match coordinator_host {
        Some(ch) => format!("\n[swarm]\ncoordinator_host = \"{ch}\"\n"),
        None => String::new(),
    };

    let extra_worker_def = if worker_host != "maxq"
        && worker_host != "kakapo"
        && worker_host != "cassowary"
    {
        format!(
            "\n[resources.definitions.{worker_host}]\ncapacity = 3\nssh_host = \"{worker_host}\"\n"
        )
    } else {
        String::new()
    };

    let order_list = if extra_worker_def.is_empty() {
        r#"["sparks", "gpu0", "gpu1", "kakapo", "cassowary", "maxq", "build", "cpu-gate"]"#
            .to_string()
    } else {
        format!(
            r#"["sparks", "gpu0", "gpu1", "kakapo", "cassowary", "maxq", "{worker_host}", "build", "cpu-gate"]"#
        )
    };

    let toml_cfg = format!(
        r#"[project]
name = "demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"
{swarm_block}
[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
yolo = true

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
yolo = true

[resources]
order = {order_list}
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"
{extra_worker_def}
[resources.definitions.build]
capacity = 5

[resources.definitions.cpu-gate]
capacity = 3

[[remote_hosts]]
host = "{worker_host}"
role = "quant-and-cpu-gate"
watch_paths = ["~/Developer/demo/peerswarm.state"]
"#
    );

    std::fs::write(root.join("peerswarm.toml"), toml_cfg).unwrap();
    std::fs::write(root.join(".gitignore"), "peerswarm.state/\n").unwrap();
    std::fs::write(root.join("README.md"), "# Worker Mode Test\n").unwrap();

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

fn setup_worker_capable_repo(coordinator_host: Option<&str>) -> (TempDir, PathBuf) {
    setup_worker_capable_repo_with_host(coordinator_host, "maxq")
}

fn setup_real_exec_mock_ssh(mock_root: &Path) -> (PathBuf, String) {
    let mock_bin = mock_root.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();

    // Mock `systemd-run`: parses `--setenv=K=V` and `--working-directory=...`, skips systemd
    // flags, records the exact invocation, and executes the real remote command after `--`!
    let sr_path = mock_bin.join("systemd-run");
    let sr_script = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
LOG_DIR={log_dir}
printf 'SYSTEMD_RUN %s\n' "$*" >> "$LOG_DIR/systemd_run.log"
WORKDIR=""
ENV_ARGS=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --)
            shift
            break
            ;;
        --setenv=*)
            ENV_ARGS+=("${{1#--setenv=}}")
            shift
            ;;
        --working-directory=*)
            WORKDIR="${{1#--working-directory=}}"
            shift
            ;;
        --unit|--description|--property|--setenv|--working-directory)
            shift 2
            ;;
        --*)
            shift
            ;;
        *)
            break
            ;;
    esac
done
if [ -n "$WORKDIR" ]; then
    cd "$WORKDIR" || exit 1
fi
exec env "${{ENV_ARGS[@]}}" "$@" 9>&-
"#,
        log_dir = tmux::shell_quote(&mock_root.display().to_string()),
    );
    std::fs::write(&sr_path, sr_script).unwrap();

    // Mock `systemctl`: reports `is-system-running` unavailable locally so coordinator uses setsid
    // fallback (zero impact on host systemd), and reports remote units ended after mock run.
    let sc_path = mock_bin.join("systemctl");
    let sc_script = r#"#!/usr/bin/env bash
set -uo pipefail
if [ "${1:-}" = "--user" ] && [ "${2:-}" = "is-system-running" ]; then
    echo "offline"
    exit 1
fi
if [ "${1:-}" = "--user" ] && [ "${2:-}" = "show" ]; then
    printf 'LoadState=not-found\nActiveState=inactive\nSubState=dead\n'
    exit 0
fi
if [ "${1:-}" = "--user" ] && [ "${2:-}" = "stop" ]; then
    exit 0
fi
exit 0
"#;
    std::fs::write(&sc_path, sc_script).unwrap();

    // Mock `ssh`: parses SSH flags (preserving stdin when `-T` is used for git bundle streaming!),
    // logs every invocation, and runs the exact remote bash script locally with mock systemd-run.
    let ssh_path = mock_bin.join("ssh");
    let ssh_script = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
LOG_DIR={log_dir}
MOCK_BIN={mock_bin}
NO_STDIN=0
while [ "$#" -gt 0 ]; do
    case "$1" in
        -n) NO_STDIN=1; shift ;;
        -T|-t|-q|-v|-f|-N) shift ;;
        -o|-p|-i|-l|-F|-W|-J) shift 2 ;;
        --) shift; break ;;
        -*) shift ;;
        *) break ;;
    esac
done
HOST="${{1:-}}"
shift || true
REMOTE_CMD="$*"
printf 'HOST=%s CMD=%s\n' "$HOST" "$REMOTE_CMD" >> "$LOG_DIR/ssh_exec.log"
export PATH="$MOCK_BIN:$PATH"
if [ "$NO_STDIN" = "1" ]; then
    exec bash -c "$REMOTE_CMD" </dev/null
else
    exec bash -c "$REMOTE_CMD"
fi
"#,
        log_dir = tmux::shell_quote(&mock_root.display().to_string()),
        mock_bin = tmux::shell_quote(&mock_bin.display().to_string()),
    );
    std::fs::write(&ssh_path, ssh_script).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for p in [&sr_path, &sc_path, &ssh_path] {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    let base_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
    (mock_bin.clone(), format!("{}:{base_path}", mock_bin.display()))
}

#[test]
fn test_council_36_worker_mode_detection_host_toml_and_coordinator_host_mismatch() {
    use peerswarm::config::{local_hostname_short, HostRole};
    use peerswarm::db;

    // 1. Untracked `<state_dir>/host.toml` enables worker mode while keeping tracked `peerswarm.toml` git-clean!
    let (_tmp1, root1) = setup_worker_capable_repo(None);
    let ws_coord = Workspace::discover(Some(&root1)).unwrap();
    assert_eq!(ws_coord.host_role, HostRole::Coordinator);
    assert!(!ws_coord.db_path.exists());

    std::fs::create_dir_all(&ws_coord.state_dir).unwrap();
    std::fs::write(
        ws_coord.state_dir.join("host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"raptor\"\n",
    )
    .unwrap();

    let ws_worker = Workspace::discover(Some(&root1)).unwrap();
    assert_eq!(ws_worker.host_role, HostRole::Worker);
    assert_eq!(ws_worker.coordinator_host.as_deref(), Some("raptor"));
    assert!(!ws_worker.db_path.exists(), "worker discovery must never create peerswarm.db");

    // I4: DB-opening boundary MUST refuse both `open_workspace_db` AND raw `open_db` on a worker host!
    let ws_db_err = db::open_workspace_db(&ws_worker).unwrap_err();
    assert!(
        ws_db_err.to_string().contains("PeerSwarm worker"),
        "expected worker refusal from open_workspace_db, got: {ws_db_err:#}"
    );
    let raw_db_err = db::open_db(&ws_worker.db_path).unwrap_err();
    assert!(
        raw_db_err.to_string().contains("PeerSwarm worker"),
        "expected worker refusal from raw open_db, got: {raw_db_err:#}"
    );
    assert!(!ws_worker.db_path.exists(), "failed worker DB open must NEVER create peerswarm.db");

    // Tracked checkout remains 100% git-clean (no host_role in tracked peerswarm.toml!)
    let git_st = Command::new("git")
        .args(["status", "--short"])
        .current_dir(&root1)
        .output()
        .unwrap();
    assert!(git_st.status.success());
    assert!(
        String::from_utf8_lossy(&git_st.stdout).trim().is_empty(),
        "repo must remain git-clean with untracked host.toml, got: {}",
        String::from_utf8_lossy(&git_st.stdout)
    );
    let tracked_toml = std::fs::read_to_string(root1.join("peerswarm.toml")).unwrap();
    assert!(!tracked_toml.contains("host_role"));

    // 2. `[swarm] coordinator_host` mismatch against local hostname automatically selects worker mode!
    let (_tmp2, root2) = setup_worker_capable_repo(Some("definitely-not-this-host-xyz"));
    let ws_mismatch = Workspace::discover(Some(&root2)).unwrap();
    assert_eq!(ws_mismatch.host_role, HostRole::Worker);
    assert_eq!(
        ws_mismatch.coordinator_host.as_deref(),
        Some("definitely-not-this-host-xyz")
    );
    assert!(!ws_mismatch.db_path.exists());

    // 3. `[swarm] coordinator_host` matching local short hostname stays Coordinator!
    if let Some(my_host) = local_hostname_short() {
        let (_tmp3, root3) = setup_worker_capable_repo(Some(&my_host));
        let ws_match = Workspace::discover(Some(&root3)).unwrap();
        assert_eq!(ws_match.host_role, HostRole::Coordinator);
        assert!(!ws_match.db_path.exists());
    }

    // 4. I4: `PEERSWARM_HOST_ROLE=coordinator` MUST NOT escalate a worker host to coordinator!
    let bin = bin_path();
    let escalate = Command::new(&bin)
        .env("PEERSWARM_HOST_ROLE", "coordinator")
        .args(["--root", root1.to_str().unwrap(), "status"])
        .output()
        .unwrap();
    assert!(!escalate.status.success());
    assert!(
        String::from_utf8_lossy(&escalate.stderr).contains("refusing PEERSWARM_HOST_ROLE=coordinator"),
        "expected escalation refusal, got: {}",
        String::from_utf8_lossy(&escalate.stderr)
    );
    assert!(!root1.join("peerswarm.state/work/peerswarm.db").exists());

    // 5. I4: Task-level `PEERSWARM_STATE_DIR` override MUST NOT bypass canonical `<repo>/peerswarm.state/host.toml`!
    let alt_state = TempDir::new().unwrap();
    let bypass_state = Command::new(&bin)
        .env_remove("PEERSWARM_HOST_ROLE")
        .env("PEERSWARM_STATE_DIR", alt_state.path())
        .args(["--root", root1.to_str().unwrap(), "item", "list"])
        .output()
        .unwrap();
    assert!(!bypass_state.status.success());
    assert!(
        String::from_utf8_lossy(&bypass_state.stderr)
            .contains("this host is a PeerSwarm worker; run coordinator commands on raptor"),
        "PEERSWARM_STATE_DIR must never bypass canonical worker host.toml: {}",
        String::from_utf8_lossy(&bypass_state.stderr)
    );
    assert!(!alt_state.path().join("work/peerswarm.db").exists());
    assert!(!root1.join("peerswarm.state/work/peerswarm.db").exists());

    // 6. Invalid PEERSWARM_HOST_ROLE env var fails closed without creating peerswarm.db!
    let bad_env = Command::new(&bin)
        .env("PEERSWARM_HOST_ROLE", "bogus-role")
        .args(["--root", root1.to_str().unwrap(), "status"])
        .output()
        .unwrap();
    assert!(!bad_env.status.success());
    assert!(String::from_utf8_lossy(&bad_env.stderr).contains("invalid host_role"));
    assert!(!root1.join("peerswarm.state/work/peerswarm.db").exists());
}

#[test]
fn test_council_36_worker_mode_lease_borrowing_and_coordinator_command_refusal() {
    use peerswarm::config::local_hostname_short;

    let worker_host = local_hostname_short().expect("test host must have a short hostname");
    let (_tmp, root) = setup_worker_capable_repo_with_host(Some("coord-primary"), &worker_host);
    let state_dir = root.join("peerswarm.state");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::write(
        state_dir.join("host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"coord-primary\"\n",
    )
    .unwrap();
    let db_path = state_dir.join("work/peerswarm.db");
    let bin = bin_path();

    // Create a real active parent claim dir with a live kernel `flock -x 9` holder + `active_fence`!
    let claim_dir = root.join("peerswarm.state/work/data/remote-units/unit-test.claim");
    std::fs::create_dir_all(&claim_dir).unwrap();
    std::fs::write(claim_dir.join("active_fence"), "42:9\n").unwrap();
    let lock_file = claim_dir.join("launch.lock");
    let lock_ready = claim_dir.join("lock_ready");
    let lock_release = claim_dir.join("lock_release");
    let mut parent_locker = Command::new("bash")
        .args([
            "-c",
            &format!(
                "exec 9>{}; flock -x 9; touch {}; while [ ! -f {} ]; do sleep 0.05; done",
                tmux::shell_quote(&lock_file.display().to_string()),
                tmux::shell_quote(&lock_ready.display().to_string()),
                tmux::shell_quote(&lock_release.display().to_string()),
            ),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&lock_ready, 5);

    let parent_slots_json = format!(r#"{{"{worker_host}":[1]}}"#);
    let clean_cmd = || {
        let mut c = Command::new(&bin);
        c.env_remove("PEERSWARM_HOST_ROLE")
            .env_remove("PEERSWARM_LOCKS_HELD")
            .env_remove("PEERSWARM_BORROWED_LOCKS")
            .env_remove("PEERSWARM_REMOTE_FENCE_ID")
            .env_remove("PEERSWARM_REMOTE_HOST")
            .env_remove("PEERSWARM_REMOTE_CLAIM_DIR")
            .env_remove("PEERSWARM_PARENT_ALLOC_SLOTS")
            .env_remove("PEERSWARM_PARENT_EXCLUSIVE")
            .env_remove("PEERSWARM_PARENT_RELEASE_BY_EPOCH")
            .env_remove("CUTEAFD_HW_LOCKS_HELD");
        c
    };

    // 1. Coordinator-only commands fail closed on worker without ever creating peerswarm.db!
    for args in [
        vec!["--root", root.to_str().unwrap(), "item", "list"],
        vec!["--root", root.to_str().unwrap(), "mail", "inbox", "--peer", "agy"],
        vec!["--root", root.to_str().unwrap(), "resource", "status"],
        vec!["--root", root.to_str().unwrap(), "job", "list"],
        vec!["--root", root.to_str().unwrap(), "status"],
    ] {
        let out = clean_cmd().args(&args).output().unwrap();
        assert!(!out.status.success(), "worker must refuse {:?}", args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("this host is a PeerSwarm worker; run coordinator commands on coord-primary"),
            "unexpected stderr for {:?}: {stderr}",
            args
        );
        assert!(!db_path.exists(), "peerswarm.db must NEVER be created on a worker");
    }

    // 2. Pure `resource canonical` works on worker with zero DB created
    let canon_out = clean_cmd()
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "canonical",
            "--locks",
            &format!("build,{worker_host}"),
        ])
        .output()
        .unwrap();
    assert!(canon_out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&canon_out.stdout).trim(),
        format!("{worker_host},build")
    );
    assert!(!db_path.exists());

    // 3. B3 + I5: Borrowing SUCCEEDS for `cpu-gate`, `build`, and `<worker_host>` ONLY when
    //    hostname matches, parent holds `<worker_host>`, AND parent claim is actively flock-held!
    //    AND `PEERSWARM_LOCKS_HELD` stays equal to `<worker_host>` (never mutates global locks!).
    for req_lock in ["cpu-gate", "build", worker_host.as_str()] {
        let out = clean_cmd()
            .env("PEERSWARM_LOCKS_HELD", &worker_host)
            .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
            .env("PEERSWARM_REMOTE_HOST", &worker_host)
            .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
            .env("PEERSWARM_PARENT_ALLOC_SLOTS", &parent_slots_json)
            .env("PEERSWARM_PARENT_EXCLUSIVE", "0")
            .env("PEERSWARM_PARENT_RELEASE_BY_EPOCH", "1900000000.0")
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "exec",
                "--locks",
                req_lock,
                "--nice",
                "5",
                "--preflight",
                "true",
                "--",
                "bash",
                "-c",
                "echo OK:$PEERSWARM_HOST_ROLE:$PEERSWARM_RESOURCE_TICKET:$PEERSWARM_REMOTE_FENCE_ID:$PEERSWARM_LOCKS_HELD:$PEERSWARM_BORROWED_LOCKS:$CUTEAFD_HW_LOCKS_HELD",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "worker borrow for {req_lock} failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        let expected = format!("OK:worker:9:42:9:{worker_host}:{req_lock}:{worker_host}");
        assert_eq!(
            stdout.trim(),
            expected,
            "I5: PEERSWARM_LOCKS_HELD must preserve actual parent locks without injecting borrowed alias"
        );
        assert!(!db_path.exists(), "peerswarm.db must NEVER exist after worker resource exec");
    }

    // 4. I5: Worker `resource hold` writes accurate parent-backed grant metadata (borrowed=true,
    //    actual parent slot [1], actual parent exclusive=false even if caller passed --exclusive,
    //    actual parent release_by_epoch=1900000000.0)!
    let ready_file = root.join("worker-hold-ready.json");
    let hold_out = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .env("PEERSWARM_PARENT_ALLOC_SLOTS", &parent_slots_json)
        .env("PEERSWARM_PARENT_EXCLUSIVE", "0")
        .env("PEERSWARM_PARENT_RELEASE_BY_EPOCH", "1900000000.0")
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "hold",
            "--locks",
            "cpu-gate",
            "--exclusive",
            "--max-run",
            "1",
            "--ready-file",
            ready_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(hold_out.status.code(), Some(124));
    assert!(ready_file.is_file(), "worker hold must write --ready-file atomically");
    let grant_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&ready_file).unwrap()).unwrap();
    assert_eq!(grant_json["ticket_seq"], 9);
    assert_eq!(grant_json["host"], worker_host);
    assert_eq!(grant_json["borrowed"], true);
    assert_eq!(grant_json["parent_fence_id"], "42:9");
    assert_eq!(grant_json["parent_host"], worker_host);
    assert_eq!(grant_json["resources"], serde_json::json!([worker_host]));
    assert_eq!(grant_json["borrowed_resources"], serde_json::json!(["cpu-gate"]));
    assert_eq!(grant_json["slots"][&worker_host], serde_json::json!([1]));
    assert_eq!(grant_json["exclusive"], false, "must reflect actual parent exclusivity, not caller flag");
    assert_eq!(grant_json["release_by_epoch"], 1900000000.0, "must preserve actual parent deadline");
    assert!(!db_path.exists(), "peerswarm.db must NEVER exist after worker resource hold");

    // 5. B3 fail-closed negative checks (every single one must exit 77 with zero peerswarm.db!):
    //    (a) Hostname mismatch (`PEERSWARM_REMOTE_HOST=other-worker-xyz`)
    let host_mismatch = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", "other-worker-xyz")
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", "other-worker-xyz")
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(host_mismatch.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&host_mismatch.stderr).contains("does not match PEERSWARM_REMOTE_HOST"));

    //    (b) Missing PEERSWARM_REMOTE_HOST (no fallback matching arbitrary remote hosts!)
    let no_host = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(no_host.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&no_host.stderr).contains("missing PEERSWARM_REMOTE_HOST"));

    //    (c) Direct `cpu-gate` in PEERSWARM_LOCKS_HELD WITHOUT holding this worker's host resource!
    let no_host_alloc = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", "cpu-gate")
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(no_host_alloc.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&no_host_alloc.stderr).contains("does not hold this worker host"));

    //    (d) Missing PEERSWARM_REMOTE_FENCE_ID / malformed fence / missing PEERSWARM_LOCKS_HELD / missing claim dir
    let no_fence = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(no_fence.status.code(), Some(77));

    let no_claim_dir = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(no_claim_dir.status.code(), Some(77));

    //    (e) Foreign resources (`gpu0`, `sparks`, `cassowary`, `build,gpu0`) MUST fail closed (exit 77)!
    for foreign in ["gpu0", "sparks", "cassowary", "build,gpu0"] {
        let out = clean_cmd()
            .env("PEERSWARM_LOCKS_HELD", &worker_host)
            .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
            .env("PEERSWARM_REMOTE_HOST", &worker_host)
            .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
            .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", foreign, "--", "true"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(77), "foreign '{foreign}' must fail closed");
    }

    //    (f) Mismatched `active_fence` content MUST fail closed (exit 77)!
    let bad_fence_id = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "99:99")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(bad_fence_id.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&bad_fence_id.stderr).contains("active fence marker"));

    //    (g) Reconciler `fenced` tombstone present MUST fail closed (exit 77)!
    std::fs::write(claim_dir.join("fenced"), "").unwrap();
    let tombstoned = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(tombstoned.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&tombstoned.stderr).contains("fenced/revoked"));
    std::fs::remove_file(claim_dir.join("fenced")).unwrap();

    //    (h) B3: Missing / empty / invalid / mismatched PEERSWARM_PARENT_ALLOC_SLOTS MUST fail closed (exit 77)!
    let no_slots = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(no_slots.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&no_slots.stderr).contains("missing PEERSWARM_PARENT_ALLOC_SLOTS"));

    for bad_slots in [
        "{}".to_string(),
        format!(r#"{{"{worker_host}":[]}}"#),
        r#"{"gpu0":[0]}"#.to_string(),
        format!(r#"{{"{worker_host}":[-1]}}"#),
    ] {
        let out = clean_cmd()
            .env("PEERSWARM_LOCKS_HELD", &worker_host)
            .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
            .env("PEERSWARM_REMOTE_HOST", &worker_host)
            .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
            .env("PEERSWARM_PARENT_ALLOC_SLOTS", &bad_slots)
            .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(77),
            "bad PEERSWARM_PARENT_ALLOC_SLOTS '{bad_slots}' must fail closed"
        );
    }

    //    (i) Canonical host identity via `host.toml` `host_name` (e.g. WSL2 `oliver` -> `maxq`):
    //        when host.toml maps this machine to `maxq`, PEERSWARM_REMOTE_HOST=maxq + LOCKS_HELD=maxq
    //        succeeds while mismatched `cassowary` still fails closed!
    std::fs::write(
        root.join("peerswarm.state/host.toml"),
        "host_role = \"worker\"\nhost_name = \"maxq\"\ncoordinator_host = \"coord-primary\"\n",
    )
    .unwrap();
    let alias_ok = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", "maxq")
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", "maxq")
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .env("PEERSWARM_PARENT_ALLOC_SLOTS", r#"{"maxq":[0]}"#)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "cpu-gate",
            "--",
            "bash",
            "-c",
            "echo ALIAS_OK",
        ])
        .output()
        .unwrap();
    assert!(
        alias_ok.status.success(),
        "host.toml host_name='maxq' must authorize PEERSWARM_REMOTE_HOST=maxq: {}",
        String::from_utf8_lossy(&alias_ok.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&alias_ok.stdout).trim(), "ALIAS_OK");
    let alias_mismatch = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", "cassowary")
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", "cassowary")
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .env("PEERSWARM_PARENT_ALLOC_SLOTS", r#"{"cassowary":[0]}"#)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(alias_mismatch.status.code(), Some(77));
    // Restore original host.toml without host_name override
    std::fs::write(
        root.join("peerswarm.state/host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"coord-primary\"\n",
    )
    .unwrap();

    //    (j) B3: Mid-run parent lease termination MUST tear down running worker `exec` child and exit 77!
    let exec_started = claim_dir.join("child.started");
    let mut live_exec = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .env("PEERSWARM_PARENT_ALLOC_SLOTS", &parent_slots_json)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "cpu-gate",
            "--stop-grace",
            "1",
            "--",
            "bash",
            "-c",
            &format!(
                "touch {}; sleep 30",
                tmux::shell_quote(&exec_started.display().to_string())
            ),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&exec_started, 5);
    // Kill/release parent launcher lock mid-run!
    std::fs::write(&lock_release, "1").unwrap();
    let _ = parent_locker.wait();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(6);
    let exec_status = loop {
        if let Some(st) = live_exec.try_wait().unwrap() {
            break st;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "B3: worker resource exec did not terminate child after parent claim ended!"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert_eq!(
        exec_status.code(),
        Some(77),
        "B3: mid-run parent claim end must terminate child and exit 77"
    );

    //    (k) Launching worker `exec` AFTER parent launcher died -> MUST fail closed (exit 77)!
    let dead_parent = clean_cmd()
        .env("PEERSWARM_LOCKS_HELD", &worker_host)
        .env("PEERSWARM_REMOTE_FENCE_ID", "42:9")
        .env("PEERSWARM_REMOTE_HOST", &worker_host)
        .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
        .env("PEERSWARM_PARENT_ALLOC_SLOTS", &parent_slots_json)
        .args(["--root", root.to_str().unwrap(), "resource", "exec", "--locks", "cpu-gate", "--", "true"])
        .output()
        .unwrap();
    assert_eq!(dead_parent.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&dead_parent.stderr).contains("not actively held"));
    assert!(!db_path.exists());
}

#[test]
fn test_council_36_remote_job_forwards_worker_lease_and_uses_in_checkout_remote_units() {
    use peerswarm::config::local_hostname_short;
    use peerswarm::jobs;

    let worker_host = local_hostname_short().expect("test host must have a short hostname");
    let (_coord_tmp, coord_root) = setup_worker_capable_repo_with_host(None, &worker_host);
    let ws = Workspace::discover(Some(&coord_root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Seed a separate "remote worker" checkout with `peerswarm.state/host.toml` (NO peerswarm.db!)
    let (_remote_tmp, remote_root) =
        setup_worker_capable_repo_with_host(Some("coord-primary"), &worker_host);
    let remote_state = remote_root.join("peerswarm.state");
    std::fs::create_dir_all(remote_state.join("work/data")).unwrap();
    std::fs::write(
        remote_state.join("host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"coord-primary\"\n",
    )
    .unwrap();
    let remote_db = remote_state.join("work/peerswarm.db");

    let mock_tmp = TempDir::new().unwrap();
    let (_mock_bin, mock_path) = setup_real_exec_mock_ssh(mock_tmp.path());
    let bin = bin_path();

    // Launch a real locked remote job (`--host <worker_host> --locks <worker_host>`) whose remote
    // command prints forwarded canonical root/state/lease env AND invokes a nested
    // `peerswarm resource exec --locks cpu-gate` on the worker (verified via real kernel flock + hostname)!
    let remote_script = format!(
        "echo ENV:$PEERSWARM_HOST_ROLE:$PEERSWARM_LOCKS_HELD:$PEERSWARM_REMOTE_FENCE_ID:$PEERSWARM_REMOTE_HOST:$PEERSWARM_ROOT:$PEERSWARM_STATE_DIR:$PEERSWARM_PARENT_ALLOC_SLOTS && {} resource exec --locks cpu-gate -- bash -c 'echo NESTED_OK:$PEERSWARM_LOCKS_HELD:$PEERSWARM_BORROWED_LOCKS'",
        tmux::shell_quote(&bin.display().to_string()),
    );
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .env_remove("PEERSWARM_HOST_ROLE")
        .env_remove("PEERSWARM_LOCKS_HELD")
        .env_remove("PEERSWARM_REMOTE_FENCE_ID")
        .env_remove("PEERSWARM_REMOTE_HOST")
        .env_remove("PEERSWARM_REMOTE_CLAIM_DIR")
        .args([
            "--root",
            coord_root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "remote-worker-gate",
            "--peer",
            "agy",
            "--host",
            &worker_host,
            "--workdir",
            remote_root.to_str().unwrap(),
            "--locks",
            &worker_host,
            "--",
            "bash",
            "-lc",
            &remote_script,
        ])
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "job run failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    let (done, timed_out) = jobs::wait_job(&ws, &conn, &rec.id.to_string(), 15).unwrap();
    assert!(!timed_out);
    let log_txt = jobs::read_job_logs(&ws, &conn, &rec.id.to_string(), 200).unwrap();
    assert_eq!(
        done.status, "succeeded",
        "remote worker job must succeed; log:\n{log_txt}"
    );
    assert_eq!(done.exit_code, Some(0));

    let remote_root_canon = remote_root.canonicalize().unwrap();
    let remote_units = remote_root_canon.join("peerswarm.state/work/data/remote-units");
    // B1: Exact remote_units_dir persisted in SQLite!
    assert_eq!(
        done.remote_units_dir.as_deref(),
        Some(remote_units.to_str().unwrap()),
        "persisted remote_units_dir must match probed in-checkout path"
    );

    // Verify forwarded worker env, canonical PEERSWARM_ROOT/PEERSWARM_STATE_DIR, real slot map,
    // and nested borrowed `cpu-gate` execution (without mutating PEERSWARM_LOCKS_HELD)!
    let expected_fence_prefix = format!("ENV:worker:{worker_host}:{}:", rec.id);
    assert!(
        log_txt.contains(&expected_fence_prefix)
            && log_txt.contains(&remote_root_canon.display().to_string())
            && log_txt.contains(&format!(r#"{{"{worker_host}":[0]}}"#)),
        "expected forwarded worker lease + canonical root + slot map in log:\n{log_txt}"
    );
    assert!(
        log_txt.contains(&format!("NESTED_OK:{worker_host}:cpu-gate")),
        "nested worker cpu-gate should succeed without mutating PEERSWARM_LOCKS_HELD:\n{log_txt}"
    );

    // Hard invariant: ZERO `peerswarm.db` created on the remote worker host!
    assert!(
        !remote_db.exists(),
        "remote worker host MUST NEVER create peerswarm.db!"
    );

    // Phase C invariant: remote `.exit`, `.log`, and `.claim` live inside persisted `remote-units/`!
    let unit_base = rec.unit_name.trim_end_matches(".service");
    assert!(remote_units.join(format!("{unit_base}.exit")).is_file());
    assert!(remote_units.join(format!("{unit_base}.log")).is_file());
    assert!(remote_units.join(format!("{unit_base}.claim")).is_dir());
    assert_eq!(
        std::fs::read_to_string(remote_units.join(format!("{unit_base}.exit")))
            .unwrap()
            .trim(),
        "0"
    );
    assert!(!PathBuf::from(format!("/tmp/{unit_base}.exit")).exists());
    assert!(!PathBuf::from(format!("/tmp/{unit_base}.claim")).exists());
}

#[test]
fn test_council_36_legacy_null_remote_units_dir_reconciles_against_tmp_after_state_dir_seeded() {
    use peerswarm::jobs;

    let (_coord_tmp, coord_root) = setup_worker_capable_repo(None);
    let ws = Workspace::discover(Some(&coord_root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();

    // Seed a remote checkout that NOW has `peerswarm.state/` (simulating staged migration AFTER
    // a legacy job had already launched with `/tmp` claims!).
    let (_remote_tmp, remote_root) = setup_worker_capable_repo(Some("raptor"));
    let remote_state = remote_root.join("peerswarm.state");
    std::fs::create_dir_all(remote_state.join("work/data/remote-units")).unwrap();

    let mock_tmp = TempDir::new().unwrap();
    let (_mock_bin, mock_path) = setup_real_exec_mock_ssh(mock_tmp.path());
    let bin = bin_path();

    let mut dead_sup = Command::new("true").spawn().unwrap();
    let dead_spid = dead_sup.id() as i64;
    let _ = dead_sup.wait();

    let unit_base = format!("peerswarm-legacy-mig-{}", std::process::id());
    let unit_name = format!("{unit_base}.service");
    let tmp_claim_dir = PathBuf::from(format!("/tmp/{unit_base}.claim"));
    let tmp_exit_file = PathBuf::from(format!("/tmp/{unit_base}.exit"));
    let _ = std::fs::remove_dir_all(&tmp_claim_dir);
    let _ = std::fs::remove_file(&tmp_exit_file);
    std::fs::create_dir_all(&tmp_claim_dir).unwrap();

    // Hold real kernel `flock -x 9` on the LEGACY `/tmp/<unit>.claim/launch.lock`!
    let lock_file = tmp_claim_dir.join("launch.lock");
    let lock_ready = tmp_claim_dir.join("ready");
    let lock_release = tmp_claim_dir.join("release");
    let mut legacy_launcher = Command::new("bash")
        .args([
            "-c",
            &format!(
                "exec 9>{}; flock -x 9; touch {}; while [ ! -f {} ]; do sleep 0.05; done",
                tmux::shell_quote(&lock_file.display().to_string()),
                tmux::shell_quote(&lock_ready.display().to_string()),
                tmux::shell_quote(&lock_release.display().to_string()),
            ),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&lock_ready, 5);

    // Insert legacy job row with `remote_units_dir = NULL` pointing at the newly-seeded remote_root!
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, pid, pid_start_ticks, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested, remote_units_dir)
         VALUES ('legacy-mig', ?1, 'maxq', 'agy', ?2, '[\"maxq\"]', 'true',
                 'data/lm.log', 'data/lm.exit', 'running', ?3, 1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'dispatching', 0, 0, NULL)",
        rusqlite::params![unit_name, remote_root.display().to_string(), dead_spid],
    )
    .unwrap();
    let job_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets
            (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"maxq\"]', 1, 0, 'held', ?1, 1, 'agy', 'lm', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
        rusqlite::params![dead_spid, job_id],
    )
    .unwrap();
    let ticket_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'maxq', 0)",
        rusqlite::params![ticket_seq],
    )
    .unwrap();
    conn.execute(
        "UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2",
        rusqlite::params![ticket_seq, job_id],
    )
    .unwrap();

    // B1: Reconciling MUST check `/tmp/<unit>.claim` (sees LAUNCHER_ALIVE!) and MUST NOT release
    //     the lease by switching to the newly seeded `peerswarm.state/work/data/remote-units/`!
    let probe1 = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", coord_root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe1.status.success());
    assert_eq!(
        jobs::get_job(&conn, job_id).unwrap().status,
        "running",
        "legacy NULL remote_units_dir job MUST keep lease fenced while /tmp claim lock is alive!"
    );
    assert_eq!(query_resource_entry(&ws, &mut conn, "maxq").held_slots, 1);
    assert!(
        !remote_state
            .join("work/data/remote-units")
            .join(format!("{unit_base}.claim"))
            .exists(),
        "reconciler must NOT create a bogus claim dir in peerswarm.state for a legacy /tmp job!"
    );

    // Release legacy `/tmp` launcher lock and write `/tmp/<unit>.exit = 0` -> reconciler fences `/tmp` and releases!
    std::fs::write(&lock_release, "1").unwrap();
    let _ = legacy_launcher.wait();
    std::fs::write(&tmp_exit_file, "0\n").unwrap();

    let probe2 = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", coord_root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe2.status.success());
    let done = jobs::get_job(&conn, job_id).unwrap();
    assert_eq!(done.status, "succeeded");
    assert_eq!(done.exit_code, Some(0));
    assert!(tmp_claim_dir.join("fenced").is_file());
    assert_eq!(query_resource_entry(&ws, &mut conn, "maxq").held_slots, 0);

    // Also verify B1: corrupted/non-absolute `remote_units_dir` fails closed and retains the allocation!
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, pid, pid_start_ticks, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested, remote_units_dir)
         VALUES ('corrupt-claim', 'peerswarm-corrupt-claim.service', 'maxq', 'agy', ?1, '[\"maxq\"]', 'true',
                 'data/cc.log', 'data/cc.exit', 'running', ?2, 1, 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_supervised', NULL, 'dispatching', 0, 0, 'relative/invalid')",
        rusqlite::params![remote_root.display().to_string(), dead_spid],
    )
    .unwrap();
    let bad_job_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets
            (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"maxq\"]', 1, 0, 'held', ?1, 1, 'agy', 'cc', ?2, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z')",
        rusqlite::params![dead_spid, bad_job_id],
    )
    .unwrap();
    let bad_tseq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'maxq', 0)",
        rusqlite::params![bad_tseq],
    )
    .unwrap();
    conn.execute(
        "UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2",
        rusqlite::params![bad_tseq, bad_job_id],
    )
    .unwrap();
    let probe3 = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", coord_root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe3.status.success());
    assert_eq!(
        jobs::get_job(&conn, bad_job_id).unwrap().status,
        "running",
        "corrupted remote_units_dir must fail closed and NOT finalize job"
    );
    assert_eq!(
        query_resource_entry(&ws, &mut conn, "maxq").held_slots,
        1,
        "corrupted remote_units_dir must retain allocation!"
    );

    let _ = std::fs::remove_dir_all(&tmp_claim_dir);
    let _ = std::fs::remove_file(&tmp_exit_file);
}

#[test]
fn test_council_36_remote_direct_persisted_paths_and_missing_exit_fails_closed() {
    use peerswarm::jobs;

    let (_coord_tmp, coord_root) = setup_worker_capable_repo(None);
    let ws = Workspace::discover(Some(&coord_root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Seeded remote checkout (ordinary workdir = remote_root, NOT inside peerswarm.state/peers/!)
    let (_remote_tmp, remote_root) = setup_worker_capable_repo(Some("raptor"));
    let remote_state = remote_root.join("peerswarm.state");
    std::fs::create_dir_all(remote_state.join("work/data")).unwrap();

    let mock_tmp = TempDir::new().unwrap();
    let (_mock_bin, mock_path) = setup_real_exec_mock_ssh(mock_tmp.path());
    let bin = bin_path();

    // 1. I7: Unlocked `remote_direct` job on seeded remote checkout probes ONCE and persists exact
    //    in-checkout `log_path`, `exit_file`, and `remote_units_dir`!
    let run_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            coord_root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "direct-seeded",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            remote_root.to_str().unwrap(),
            "--",
            "bash",
            "-lc",
            "echo DIRECT_SEEDED_OK",
        ])
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "remote_direct failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let rec: peerswarm::models::JobRecord = serde_json::from_slice(&run_out.stdout).unwrap();
    let remote_units = remote_root
        .canonicalize()
        .unwrap()
        .join("peerswarm.state/work/data/remote-units");
    let expected_prefix = format!("maxq:{}/", remote_units.display());
    assert_eq!(rec.remote_units_dir.as_deref(), Some(remote_units.to_str().unwrap()));
    assert!(
        rec.log_path.starts_with(&expected_prefix),
        "I7: remote_direct log_path must match actual in-checkout path: {}",
        rec.log_path
    );
    assert!(
        rec.exit_file.starts_with(&expected_prefix),
        "I7: remote_direct exit_file must match actual in-checkout path: {}",
        rec.exit_file
    );

    // Delete the remote `.exit` file BEFORE refresh -> I7: missing exit evidence MUST NOT become exit=0 success!
    let exit_path = rec.exit_file.split_once(':').unwrap().1;
    assert!(Path::new(exit_path).is_file());
    std::fs::remove_file(exit_path).unwrap();

    let probe = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", coord_root.to_str().unwrap(), "job", "list", "--probe-remotes"])
        .output()
        .unwrap();
    assert!(probe.status.success());
    let after = jobs::get_job(&conn, rec.id).unwrap();
    assert_eq!(
        after.status, "failed",
        "I7: missing remote .exit file must NEVER mark remote_direct job succeeded: {:?}",
        after
    );
    assert_eq!(after.exit_code, Some(137));

    // Also verify log retrieval still reads the exact persisted in-checkout log!
    let logs_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", coord_root.to_str().unwrap(), "job", "logs", &rec.id.to_string()])
        .output()
        .unwrap();
    assert!(logs_out.status.success());
    assert!(
        String::from_utf8_lossy(&logs_out.stdout).contains("DIRECT_SEEDED_OK"),
        "expected persisted in-checkout remote log output, got: {}",
        String::from_utf8_lossy(&logs_out.stdout)
    );

    // 2. I8: If remote artifact/exit-file publication fails (read-only `remote-units`), the
    //    remote wrapper MUST fail non-zero even when the payload (`true`) exits 0!
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&remote_units, std::fs::Permissions::from_mode(0o555)).unwrap();
    let ro_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            coord_root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "direct-ro-exit",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            remote_root.to_str().unwrap(),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    std::fs::set_permissions(&remote_units, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        !ro_out.status.success(),
        "I8: read-only remote-units preventing .exit/log publication must fail non-zero even for `true`"
    );
}

#[test]
fn test_council_36_git_native_sync_multilevel_submodules_immutable_generations_and_uninit_refusal() {
    use peerswarm::jobs;

    let tmp = TempDir::new().unwrap();
    let inner_upstream = tmp.path().join("inner-upstream");
    let outer_upstream = tmp.path().join("outer-upstream");
    let local_repo = tmp.path().join("local-cuteafd");
    let remote_repo = tmp.path().join("remote-cuteafd");

    let run_git = |dir: &Path, args: &[&str]| -> String {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} in {} failed:\nstdout={}\nstderr={}",
            args,
            dir.display(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    // 1. Build a 2-level nested submodule hierarchy: local_repo -> third_party/outer -> deps/inner
    std::fs::create_dir_all(&inner_upstream).unwrap();
    run_git(&inner_upstream, &["init", "-b", "main"]);
    run_git(&inner_upstream, &["config", "user.email", "test@peerswarm.local"]);
    run_git(&inner_upstream, &["config", "user.name", "PeerSwarm Test"]);
    std::fs::write(inner_upstream.join("leaf.h"), "#define LEAF_VER 1\n").unwrap();
    run_git(&inner_upstream, &["add", "."]);
    run_git(&inner_upstream, &["commit", "-m", "inner v1"]);

    std::fs::create_dir_all(&outer_upstream).unwrap();
    run_git(&outer_upstream, &["init", "-b", "main"]);
    run_git(&outer_upstream, &["config", "user.email", "test@peerswarm.local"]);
    run_git(&outer_upstream, &["config", "user.name", "PeerSwarm Test"]);
    std::fs::write(outer_upstream.join("kernel.cu"), "// outer v1\n").unwrap();
    run_git(
        &outer_upstream,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            inner_upstream.to_str().unwrap(),
            "deps/inner",
        ],
    );
    run_git(&outer_upstream, &["add", "."]);
    run_git(&outer_upstream, &["commit", "-m", "outer v1 with inner"]);

    std::fs::create_dir_all(&local_repo).unwrap();
    run_git(&local_repo, &["init", "-b", "dev"]);
    run_git(&local_repo, &["config", "user.email", "test@peerswarm.local"]);
    run_git(&local_repo, &["config", "user.name", "PeerSwarm Test"]);
    let toml_cfg = r#"[project]
name = "demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
yolo = true

[resources]
order = ["maxq", "build", "cpu-gate"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.build]
capacity = 2

[resources.definitions.cpu-gate]
capacity = 2
"#;
    std::fs::write(local_repo.join("peerswarm.toml"), toml_cfg).unwrap();
    std::fs::write(local_repo.join(".gitignore"), "peerswarm.state/\n").unwrap();
    std::fs::write(local_repo.join("app.txt"), "super-v1\n").unwrap();
    run_git(
        &local_repo,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            outer_upstream.to_str().unwrap(),
            "third_party/outer",
        ],
    );
    run_git(
        &local_repo,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
            "--recursive",
        ],
    );
    run_git(&local_repo, &["add", "."]);
    run_git(&local_repo, &["commit", "-m", "super v1"]);

    // 2. Clone into `remote_repo` (WITHOUT submodules initialized!) + seed worker `host.toml`
    run_git(
        tmp.path(),
        &[
            "clone",
            local_repo.to_str().unwrap(),
            remote_repo.to_str().unwrap(),
        ],
    );
    let remote_state = remote_repo.join("peerswarm.state");
    std::fs::create_dir_all(remote_state.join("work/data")).unwrap();
    std::fs::write(
        remote_state.join("host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"raptor\"\n",
    )
    .unwrap();

    // DELETE BOTH upstream repos so remote CANNOT fetch anything from upstream!
    std::fs::remove_dir_all(&inner_upstream).unwrap();
    std::fs::remove_dir_all(&outer_upstream).unwrap();

    // 3. Make UNPUBLISHED local commits at BOTH nested levels (inner v2 -> outer v2 -> super v2)!
    let local_outer = local_repo.join("third_party/outer");
    let local_inner = local_outer.join("deps/inner");
    std::fs::write(local_inner.join("leaf.h"), "#define LEAF_VER 200\n").unwrap();
    run_git(&local_inner, &["add", "."]);
    run_git(&local_inner, &["commit", "-m", "inner v2 unpublished"]);
    let expected_inner_v2 = run_git(&local_inner, &["rev-parse", "HEAD"]);

    std::fs::write(local_outer.join("kernel.cu"), "// outer v2 unpublished\n").unwrap();
    run_git(&local_outer, &["add", "kernel.cu", "deps/inner"]);
    run_git(&local_outer, &["commit", "-m", "outer v2 unpublished"]);
    let expected_outer_v2 = run_git(&local_outer, &["rev-parse", "HEAD"]);

    std::fs::write(local_repo.join("app.txt"), "super-v2\n").unwrap();
    run_git(&local_repo, &["add", "app.txt", "third_party/outer"]);
    run_git(&local_repo, &["commit", "-m", "super v2"]);
    let expected_super_v2 = run_git(&local_repo, &["rev-parse", "HEAD"]);

    let ws = Workspace::discover(Some(&local_repo)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    let mock_tmp = TempDir::new().unwrap();
    let (_mock_bin, mock_path) = setup_real_exec_mock_ssh(mock_tmp.path());

    // 4. I6: Uninitialized submodule in a local clone MUST cause `--sync` to fail closed!
    let uninit_local = tmp.path().join("uninit-local");
    run_git(
        tmp.path(),
        &[
            "clone",
            local_repo.to_str().unwrap(),
            uninit_local.to_str().unwrap(),
        ],
    );
    let sync_uninit = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_REPO", &remote_repo)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "bad-uninit-sub",
            "--host",
            "maxq",
            "--workdir",
            uninit_local.to_str().unwrap(),
            "--sync",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!sync_uninit.status.success(), "I6: uninitialized submodule must fail closed!");
    assert!(
        String::from_utf8_lossy(&sync_uninit.stderr).contains("is not initialized locally"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&sync_uninit.stderr)
    );

    // 5. Run job #1 with `--sync --sync-slug sync-demo` on v2 (multi-level unpublished submodules!)
    let run1 = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_REPO", &remote_repo)
        .env_remove("PEERSWARM_HOST_ROLE")
        .env_remove("PEERSWARM_LOCKS_HELD")
        .env_remove("PEERSWARM_REMOTE_FENCE_ID")
        .env_remove("PEERSWARM_REMOTE_HOST")
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "sync-gate-v2",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--locks",
            "maxq",
            "--sync",
            "--sync-slug",
            "sync-demo",
            "--",
            "bash",
            "-lc",
            "echo PWD:$PWD && echo APP:$(cat app.txt) && echo OUTER:$(cat third_party/outer/kernel.cu) && echo INNER:$(cat third_party/outer/deps/inner/leaf.h)",
        ])
        .output()
        .unwrap();
    assert!(
        run1.status.success(),
        "--sync job #1 failed: stderr={}",
        String::from_utf8_lossy(&run1.stderr)
    );
    let rec1: peerswarm::models::JobRecord = serde_json::from_slice(&run1.stdout).unwrap();
    let wt1 = remote_repo
        .canonicalize()
        .unwrap()
        .join(format!("peerswarm.state/peers/agy/tasks/sync-demo/j{}", rec1.id));
    assert_eq!(PathBuf::from(&rec1.workdir), wt1);
    assert!(
        remote_repo
            .canonicalize()
            .unwrap()
            .join(format!("peerswarm.state/peers/agy/tasks/sync-demo/j{}.owner.json", rec1.id))
            .is_file(),
        "B2: immutable generation must record atomic ownership file"
    );

    let (done1, to1) = jobs::wait_job(&ws, &conn, &rec1.id.to_string(), 15).unwrap();
    assert!(!to1);
    let log1 = jobs::read_job_logs(&ws, &conn, &rec1.id.to_string(), 200).unwrap();
    assert_eq!(done1.status, "succeeded", "synced job #1 failed:\n{log1}");
    assert!(log1.contains("APP:super-v2"));
    assert!(log1.contains("OUTER:// outer v2 unpublished"));
    assert!(log1.contains("INNER:#define LEAF_VER 200"));
    assert_eq!(run_git(&wt1, &["rev-parse", "HEAD"]), expected_super_v2);
    assert_eq!(run_git(&wt1.join("third_party/outer"), &["rev-parse", "HEAD"]), expected_outer_v2);
    assert_eq!(
        run_git(&wt1.join("third_party/outer/deps/inner"), &["rev-parse", "HEAD"]),
        expected_inner_v2
    );
    assert!(run_git(&wt1, &["status", "--short"]).is_empty());
    assert!(!remote_state.join("work/peerswarm.db").exists());

    // 6. B2: Commit v3 at both levels and submit job #2 with the EXACT SAME `--sync-slug sync-demo`!
    //    Job #2 MUST materialize an immutable new generation `j<id2>` WITHOUT clobbering `j<id1>`!
    std::fs::write(local_inner.join("leaf.h"), "#define LEAF_VER 300\n").unwrap();
    run_git(&local_inner, &["add", "."]);
    run_git(&local_inner, &["commit", "-m", "inner v3"]);
    let expected_inner_v3 = run_git(&local_inner, &["rev-parse", "HEAD"]);

    std::fs::write(local_outer.join("kernel.cu"), "// outer v3\n").unwrap();
    run_git(&local_outer, &["add", "kernel.cu", "deps/inner"]);
    run_git(&local_outer, &["commit", "-m", "outer v3"]);
    let expected_outer_v3 = run_git(&local_outer, &["rev-parse", "HEAD"]);

    std::fs::write(local_repo.join("app.txt"), "super-v3\n").unwrap();
    run_git(&local_repo, &["add", "app.txt", "third_party/outer"]);
    run_git(&local_repo, &["commit", "-m", "super v3"]);
    let expected_super_v3 = run_git(&local_repo, &["rev-parse", "HEAD"]);

    let run2 = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_REPO", &remote_repo)
        .env_remove("PEERSWARM_HOST_ROLE")
        .env_remove("PEERSWARM_LOCKS_HELD")
        .env_remove("PEERSWARM_REMOTE_FENCE_ID")
        .env_remove("PEERSWARM_REMOTE_HOST")
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "sync-gate-v3",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--locks",
            "maxq",
            "--sync",
            "--sync-slug",
            "sync-demo",
            "--",
            "bash",
            "-lc",
            "cat third_party/outer/deps/inner/leaf.h",
        ])
        .output()
        .unwrap();
    assert!(run2.status.success(), "v3 sync failed: {}", String::from_utf8_lossy(&run2.stderr));
    let rec2: peerswarm::models::JobRecord = serde_json::from_slice(&run2.stdout).unwrap();
    let wt2 = remote_repo
        .canonicalize()
        .unwrap()
        .join(format!("peerswarm.state/peers/agy/tasks/sync-demo/j{}", rec2.id));
    assert_ne!(wt1, wt2, "B2: overlapping/repeated --sync-slug must get distinct immutable generation");
    let (done2, to2) = jobs::wait_job(&ws, &conn, &rec2.id.to_string(), 15).unwrap();
    assert!(!to2);
    assert_eq!(done2.status, "succeeded");
    let log2 = jobs::read_job_logs(&ws, &conn, &rec2.id.to_string(), 100).unwrap();
    assert!(log2.contains("#define LEAF_VER 300"));

    // Verify generation 2 has v3 AND generation 1 STILL has v2 untouched!
    assert_eq!(run_git(&wt2, &["rev-parse", "HEAD"]), expected_super_v3);
    assert_eq!(run_git(&wt2.join("third_party/outer"), &["rev-parse", "HEAD"]), expected_outer_v3);
    assert_eq!(
        run_git(&wt2.join("third_party/outer/deps/inner"), &["rev-parse", "HEAD"]),
        expected_inner_v3
    );
    assert_eq!(
        run_git(&wt1, &["rev-parse", "HEAD"]),
        expected_super_v2,
        "B2: generation 1 must remain completely immutable after generation 2 sync!"
    );
    assert_eq!(
        run_git(&wt1.join("third_party/outer/deps/inner"), &["rev-parse", "HEAD"]),
        expected_inner_v2
    );

    // 7. B2: Existing unowned file/worktree at `tasks/<slug>` is refused (never deleted) and records failed durable job!
    let unowned_slug = remote_repo.join("peerswarm.state/peers/agy/tasks/unowned-collision");
    std::fs::create_dir_all(&unowned_slug).unwrap();
    std::fs::write(unowned_slug.join(".git"), "gitdir: /some/manual/tree\n").unwrap();
    std::fs::write(unowned_slug.join("keep.txt"), "precious\n").unwrap();

    let collide = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_REMOTE_REPO", &remote_repo)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "sync-unowned",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--sync",
            "--sync-slug",
            "unowned-collision",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!collide.status.success(), "B2: must refuse existing unowned path");
    assert!(
        String::from_utf8_lossy(&collide.stderr).contains("existing unowned file or worktree"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&collide.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(unowned_slug.join("keep.txt")).unwrap(),
        "precious\n",
        "B2: unowned tree data must NEVER be deleted!"
    );
    let failed_sync = jobs::resolve_job(&conn, "sync-unowned").unwrap();
    assert_eq!(failed_sync.status, "failed", "I8: sync failure must be durably recorded in SQLite");
    let owner1: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{}.owner.json", wt1.display())).unwrap(),
    )
    .unwrap();
    assert_eq!(
        owner1["status"], "ready",
        "I6: verified generation owner.json must transition staging -> ready"
    );
}

#[test]
fn test_council_36_review_39_staging_cas_hostname_db_guard_tee_failure_and_sync_deadline() {
    use peerswarm::db::open_db;
    use peerswarm::jobs;
    use peerswarm::proc_util::current_pid_and_ticks;

    // 1. B2: Remote-direct `staging` job is NOT prematurely finalized by collector refresh while
    //    launcher PID is alive; `stop_job` cancels it cleanly with ZERO SSH, and atomic CAS
    //    `claim_remote_direct_dispatch` refuses dispatch!
    let (_coord_tmp, coord_root) = setup_worker_capable_repo(None);
    let ws = Workspace::discover(Some(&coord_root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    let (my_pid, my_ticks) = current_pid_and_ticks();
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested,
             launcher_pid, launcher_pid_start_ticks, remote_units_dir)
         VALUES ('staging-direct', 'peerswarm-staging-direct.service', 'maxq', 'agy', '.', '[]', 'true',
                 'maxq:/tmp/peerswarm-staging-direct.log', 'maxq:/tmp/peerswarm-staging-direct.exit',
                 'staging', 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_direct', NULL, NULL, 0, 0, ?1, ?2, NULL)",
        rusqlite::params![my_pid, my_ticks],
    )
    .unwrap();
    let staging_id = conn.last_insert_rowid();

    // Collector refresh (even with probe_remotes=true) MUST leave live `staging` job untouched!
    let refreshed = jobs::refresh_running_jobs(&ws, &conn, true).unwrap();
    assert_eq!(refreshed, 0);
    assert_eq!(jobs::get_job(&conn, staging_id).unwrap().status, "staging");

    // Canceling a `staging` job transitions it to `stopped` cleanly (zero SSH!), and atomic CAS
    // `claim_remote_direct_dispatch` MUST return false (refusing remote dispatch!).
    let stopped = jobs::stop_job(&ws, &conn, &staging_id.to_string()).unwrap();
    assert_eq!(stopped.status, "stopped");
    assert!(stopped.cancel_requested);
    let claimed = jobs::claim_remote_direct_dispatch(
        &conn,
        staging_id,
        "maxq:/tmp/peerswarm-staging-direct.log",
        "maxq:/tmp/peerswarm-staging-direct.exit",
        "/tmp",
    )
    .unwrap();
    assert!(
        !claimed,
        "B2: canceled staging job MUST fail atomic dispatch CAS and never dispatch"
    );
    assert_eq!(jobs::get_job(&conn, staging_id).unwrap().status, "stopped");

    // 1b. Review #41 B2: Two-step `'staging' -> 'dispatching' -> ('running' | CancelRequested | 'failed')`:
    //     collector MUST leave live `'dispatching'` jobs untouched until SSH acks!
    conn.execute(
        "INSERT INTO jobs
            (name, unit_name, host, peer_id, workdir, locks_json, command,
             log_path, exit_file, status, notify_master, started_at, last_checked_at,
             exec_mode, ticket_seq, remote_phase, cancel_requested, terminate_requested,
             launcher_pid, launcher_pid_start_ticks, remote_units_dir)
         VALUES ('dispatch-cas', 'peerswarm-dispatch-cas.service', 'maxq', 'agy', '.', '[]', 'true',
                 'maxq:/tmp/d.log', 'maxq:/tmp/d.exit',
                 'staging', 0, '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z',
                 'remote_direct', NULL, NULL, 0, 0, ?1, ?2, NULL)",
        rusqlite::params![my_pid, my_ticks],
    )
    .unwrap();
    let disp_id = conn.last_insert_rowid();
    assert!(jobs::claim_remote_direct_dispatch(
        &conn,
        disp_id,
        "maxq:/tmp/d.log",
        "maxq:/tmp/d.exit",
        "/tmp",
    )
    .unwrap());
    assert_eq!(jobs::get_job(&conn, disp_id).unwrap().status, "dispatching");
    assert_eq!(jobs::refresh_running_jobs(&ws, &conn, true).unwrap(), 0);
    assert_eq!(jobs::get_job(&conn, disp_id).unwrap().status, "dispatching");
    // Simulate concurrent cancel during `'dispatching'` -> `complete_remote_direct_dispatch` detects it!
    conn.execute(
        "UPDATE jobs SET cancel_requested = 1 WHERE id = ?1",
        rusqlite::params![disp_id],
    )
    .unwrap();
    assert_eq!(
        jobs::complete_remote_direct_dispatch(&conn, disp_id).unwrap(),
        jobs::RemoteDirectComplete::CancelRequested
    );
    assert_eq!(jobs::get_job(&conn, disp_id).unwrap().status, "dispatching");
    // And clear cancel_requested -> clean ack promotes `'dispatching' -> 'running'`, and fail CAS is a no-op once `'running'`.
    conn.execute(
        "UPDATE jobs SET cancel_requested = 0 WHERE id = ?1",
        rusqlite::params![disp_id],
    )
    .unwrap();
    assert_eq!(
        jobs::complete_remote_direct_dispatch(&conn, disp_id).unwrap(),
        jobs::RemoteDirectComplete::Running
    );
    assert_eq!(jobs::get_job(&conn, disp_id).unwrap().status, "running");
    assert!(!jobs::fail_remote_direct_dispatch(&conn, disp_id).unwrap());
    // Mark terminal so it doesn't interfere with later steps
    conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", rusqlite::params![disp_id])
        .unwrap();

    // 2. I4: Raw `db::open_db` refuses on hostname-derived worker identity (`[swarm] coordinator_host`)
    //    even WITHOUT `host.toml`!
    let (_w_tmp, w_root) = setup_worker_capable_repo(Some("definitely-another-coordinator-host"));
    let w_db = w_root.join("peerswarm.state/work/peerswarm.db");
    assert!(!w_root.join("peerswarm.state/host.toml").exists());
    let raw_open_err = open_db(&w_db)
        .expect_err("I4: raw open_db must refuse hostname-derived worker even without host.toml");
    assert!(
        raw_open_err.to_string().contains("PeerSwarm worker"),
        "unexpected error: {raw_open_err:#}"
    );
    assert!(!w_db.exists(), "I4: raw open_db must NEVER create worker DB");

    // Also verify task-local override `host.toml` cannot override tracked `coordinator_host`!
    let alt_state = w_root.join("task-alt-state");
    std::fs::create_dir_all(&alt_state).unwrap();
    let local_host = peerswarm::config::local_hostname_short().unwrap();
    std::fs::write(
        alt_state.join("host.toml"),
        format!("coordinator_host = \"{local_host}\"\n"),
    )
    .unwrap();
    let bin = bin_path();
    let ov_check = Command::new(&bin)
        .env_remove("PEERSWARM_HOST_ROLE")
        .env("PEERSWARM_STATE_DIR", &alt_state)
        .args(["--root", w_root.to_str().unwrap(), "status"])
        .output()
        .unwrap();
    assert!(
        !ov_check.status.success(),
        "I4: task-local host.toml coordinator_host must NOT override tracked peerswarm.toml coordinator_host!"
    );
    assert!(!alt_state.join("work/peerswarm.db").exists());

    // 3. I5: Pipeline `tee` failure (unwritable log path while `.exit` IS writable and payload is `true`)
    //    MUST record non-zero exit via single-snapshot `PIPESTATUS[@]` (NEVER 0)!
    let (_rem_tmp, rem_root) = setup_worker_capable_repo(Some("raptor"));
    let rem_units = rem_root
        .canonicalize()
        .unwrap()
        .join("peerswarm.state/work/data/remote-units");
    std::fs::create_dir_all(&rem_units).unwrap();
    // Custom mock SSH that makes the target `$PEERSWARM_REMOTE_LOG` path a directory BEFORE running
    // the remote wrapper, so `tee -a` fails while `$PEERSWARM_REMOTE_EXIT` IS writable!
    let tee_mock_tmp = TempDir::new().unwrap();
    let (tee_mock_bin, tee_mock_path) = setup_real_exec_mock_ssh(tee_mock_tmp.path());
    let orig_sr = std::fs::read_to_string(tee_mock_bin.join("systemd-run")).unwrap();
    let patched_sr = orig_sr.replace(
        "exec env \"${ENV_ARGS[@]}\" \"$@\" 9>&-",
        "for kv in \"${ENV_ARGS[@]}\"; do case \"$kv\" in PEERSWARM_REMOTE_LOG=*) mkdir -p \"${kv#PEERSWARM_REMOTE_LOG=}\" ;; esac; done\nexec env \"${ENV_ARGS[@]}\" \"$@\" 9>&-",
    );
    assert_ne!(orig_sr, patched_sr, "mock systemd-run patch must apply");
    std::fs::write(tee_mock_bin.join("systemd-run"), patched_sr).unwrap();

    let tee_fail = Command::new(&bin)
        .env("PATH", &tee_mock_path)
        .args([
            "--root",
            coord_root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "tee-fail-check",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            rem_root.to_str().unwrap(),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        !tee_fail.status.success(),
        "I5: tee failure on unwritable log must fail non-zero even when payload is `true`"
    );
    let tee_job = jobs::resolve_job(&conn, "tee-fail-check").unwrap();
    assert_eq!(tee_job.status, "failed");
    let tee_exit_path = tee_job.exit_file.split_once(':').unwrap().1;
    let tee_exit_val = std::fs::read_to_string(tee_exit_path).unwrap();
    assert_ne!(
        tee_exit_val.trim(),
        "0",
        "I5: .exit file MUST NOT record 0 when tee failed (got {:?})",
        tee_exit_val
    );

    // 4. I6: Local git bundle creation obeys overall `PEERSWARM_SYNC_TIMEOUT_SECS` deadline!
    let sync_tmp = TempDir::new().unwrap();
    let local_git = sync_tmp.path().join("local-sync");
    let remote_git = sync_tmp.path().join("remote-sync");
    std::fs::create_dir_all(&local_git).unwrap();
    let run_git = |dir: &Path, args: &[&str]| {
        let out = Command::new("git").args(args).current_dir(dir).output().unwrap();
        assert!(out.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
    };
    run_git(&local_git, &["init", "-b", "dev"]);
    run_git(&local_git, &["config", "user.email", "t@peerswarm.local"]);
    run_git(&local_git, &["config", "user.name", "Test"]);
    std::fs::write(local_git.join(".gitignore"), "peerswarm.state/\n").unwrap();
    std::fs::write(
        local_git.join("peerswarm.toml"),
        "[project]\nname = \"demo\"\nintegration_branch = \"dev\"\nstate_dir = \"peerswarm.state\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"gemini\"\n\n[resources]\norder = [\"maxq\", \"build\", \"cpu-gate\"]\n\n[resources.definitions.maxq]\ncapacity = 1\nssh_host = \"maxq\"\n",
    )
    .unwrap();
    run_git(&local_git, &["add", "."]);
    run_git(&local_git, &["commit", "-m", "init"]);
    run_git(sync_tmp.path(), &["clone", local_git.to_str().unwrap(), remote_git.to_str().unwrap()]);
    std::fs::create_dir_all(remote_git.join("peerswarm.state/work/data")).unwrap();
    // Add a new local commit so bundle creation MUST run
    std::fs::write(local_git.join("extra.txt"), "v2\n").unwrap();
    run_git(&local_git, &["add", "extra.txt"]);
    run_git(&local_git, &["commit", "-m", "v2"]);

    let lws = Workspace::discover(Some(&local_git)).unwrap();
    state::init_workspace(&lws, true).unwrap();
    let lconn = open_workspace_db(&lws).unwrap();

    // Wrap `git` so `bundle create` sleeps 5s while `PEERSWARM_SYNC_TIMEOUT_SECS=1`!
    let slow_mock_tmp = TempDir::new().unwrap();
    let (slow_bin, slow_path) = setup_real_exec_mock_ssh(slow_mock_tmp.path());
    let real_git = String::from_utf8_lossy(
        &Command::new("which").arg("git").output().unwrap().stdout,
    )
    .trim()
    .to_string();
    let slow_git = slow_bin.join("git");
    std::fs::write(
        &slow_git,
        format!(
            "#!/usr/bin/env bash\nfor arg in \"$@\"; do\n  if [ \"$arg\" = \"bundle\" ]; then sleep 5; fi\ndone\nexec {} \"$@\"\n",
            tmux::shell_quote(&real_git)
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&slow_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let t0 = std::time::Instant::now();
    let timed_out_sync = Command::new(&bin)
        .env("PATH", &slow_path)
        .env("PEERSWARM_REMOTE_REPO", &remote_git)
        .env("PEERSWARM_SYNC_TIMEOUT_SECS", "1")
        .args([
            "--root",
            local_git.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "slow-bundle-timeout",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_git.to_str().unwrap(),
            "--sync",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    let elapsed = t0.elapsed();
    assert!(
        !timed_out_sync.status.success(),
        "I6: slow local git bundle must fail when sync deadline expires"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(4),
        "I6: local git bundle must be killed promptly at 1s deadline (took {:?})",
        elapsed
    );
    let err_s = String::from_utf8_lossy(&timed_out_sync.stderr);
    assert!(
        err_s.contains("timed out") || err_s.contains("deadline"),
        "expected timeout error in stderr, got: {err_s}"
    );
    let timed_job = jobs::resolve_job(&lconn, "slow-bundle-timeout").unwrap();
    assert_eq!(timed_job.status, "failed");

    // 4b. Review #41 I6: Local git snapshot inspection (`ls-tree` in `collect_recursive_gitlinks`)
    //     also obeys the same `PEERSWARM_SYNC_TIMEOUT_SECS` deadline!
    std::fs::write(
        &slow_git,
        format!(
            "#!/usr/bin/env bash\nfor arg in \"$@\"; do\n  if [ \"$arg\" = \"ls-tree\" ]; then sleep 5; fi\ndone\nexec {} \"$@\"\n",
            tmux::shell_quote(&real_git)
        ),
    )
    .unwrap();
    let t1 = std::time::Instant::now();
    let slow_inspect = Command::new(&bin)
        .env("PATH", &slow_path)
        .env("PEERSWARM_REMOTE_REPO", &remote_git)
        .env("PEERSWARM_SYNC_TIMEOUT_SECS", "1")
        .args([
            "--root",
            local_git.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "slow-lstree-timeout",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_git.to_str().unwrap(),
            "--sync",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    let elapsed_inspect = t1.elapsed();
    assert!(
        !slow_inspect.status.success(),
        "I6: slow local git ls-tree must fail when sync deadline expires"
    );
    assert!(
        elapsed_inspect < std::time::Duration::from_secs(4),
        "I6: local git ls-tree must be killed promptly at 1s deadline (took {:?})",
        elapsed_inspect
    );
    let err_inspect = String::from_utf8_lossy(&slow_inspect.stderr);
    assert!(
        err_inspect.contains("timed out") || err_inspect.contains("deadline"),
        "expected timeout error from slow ls-tree, got: {err_inspect}"
    );
}
