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

/// Review #168 (B1): Runs single-threaded BEFORE `main()` and BEFORE `cargo test` spawns any
/// worker threads. Sets `PEERSWARM_TEST_TMUX_ISOLATION=1` in the test process environment (and
/// clears inherited `TMUX`/`TMUX_TMPDIR`/socket vars) plus enables the in-process flag so EVERY
/// child `peerswarm` process (all 135+ `Command::new(bin_path())` spawns) inherits fail-closed
/// tmux isolation automatically and can NEVER contact the live default tmux server.
#[cfg(target_os = "linux")]
#[used]
#[link_section = ".init_array"]
static INIT_TEST_TMUX_ISOLATION: extern "C" fn() = {
    extern "C" fn init_test_tmux_isolation() {
        unsafe {
            let set_key = std::ffi::CString::new(peerswarm::tmux::ENV_TEST_TMUX_ISOLATION).unwrap();
            let set_val = std::ffi::CString::new("1").unwrap();
            libc::setenv(set_key.as_ptr(), set_val.as_ptr(), 1);
            for unset_name in [
                "TMUX",
                "TMUX_TMPDIR",
                "PEERSWARM_TMUX_SOCKET",
                peerswarm::tmux::ENV_TEST_TMUX_SOCKET,
                peerswarm::tmux::ENV_TEST_TMUX_ROOT,
            ] {
                let k = std::ffi::CString::new(unset_name).unwrap();
                libc::unsetenv(k.as_ptr());
            }
        }
        peerswarm::tmux::enable_process_test_tmux_isolation();
    }
    init_test_tmux_isolation
};

/// RAII child-process guard that spawns the child in its own process group (`process_group(0)`
/// on Unix) and terminates the entire process group (child + grandchildren like `mock-ssh` /
/// `sleep`) deterministically on `Drop` (including unwinding panics).
struct ChildGroupGuard {
    child: std::process::Child,
    reaped: bool,
}

impl ChildGroupGuard {
    fn spawn(cmd: &mut Command) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let child = cmd.spawn().expect("failed spawning guarded child process");
        Self {
            child,
            reaped: false,
        }
    }

    fn terminate_and_wait(&mut self) {
        if self.reaped {
            return;
        }
        let pid = self.child.id() as libc::pid_t;
        #[cfg(unix)]
        unsafe {
            // Send SIGTERM to the entire process group first, then escalate to SIGKILL if needed
            let _ = libc::kill(-pid, libc::SIGTERM);
        }
        let dl = Instant::now() + Duration::from_millis(300);
        while Instant::now() < dl {
            if let Ok(Some(_)) = self.child.try_wait() {
                self.reaped = true;
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        #[cfg(unix)]
        unsafe {
            let _ = libc::kill(-pid, libc::SIGKILL);
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.reaped = true;
    }
}

impl Drop for ChildGroupGuard {
    fn drop(&mut self) {
        self.terminate_and_wait();
    }
}

/// Item #72 (Review #182 `[I1]`/`[N2]`): Runs single-threaded BEFORE `main()` and BEFORE
/// `cargo test --test integration` spawns any worker threads (`libc::unsetenv` requires
/// single-threaded execution). Strips ALL inherited `PEERSWARM_*` env vars (preserving only
/// `PEERSWARM_TEST_TMUX_*`) and activates test DB path isolation so NO integration test can ever
/// inherit `PEERSWARM_STATE_DIR` / `PEERSWARM_ROOT` from a parent durable job and mutate live
/// state. Uses `.init_array` on Linux and `__DATA,__mod_init_func` on macOS.
///
/// Integration tests link against the non-`cfg(test)` library, so unsupported targets fail closed
/// at compile time rather than silently running without `TEST_ENV_ISOLATION_ACTIVE`.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!(
    "peerswarm integration test env sanitizer requires a Linux (.init_array) or macOS (__DATA,__mod_init_func) pre-main constructor; unsupported target would run without test-env isolation"
);

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[used]
#[cfg_attr(target_os = "linux", link_section = ".init_array")]
#[cfg_attr(target_os = "macos", link_section = "__DATA,__mod_init_func")]
static INIT_INTEGRATION_TEST_ENV_ISOLATION: extern "C" fn() = {
    extern "C" fn init_integration_test_env_isolation() {
        // SAFETY: Runs as a dynamic-loader pre-`main` constructor before `main()` or the Rust
        // test harness starts any worker threads, so mutating `environ` via `unsetenv` is
        // strictly single-threaded.
        unsafe {
            peerswarm::config::strip_inherited_peerswarm_env_vars();
        }
    }
    init_integration_test_env_isolation
};
fn setup_temp_repo() -> (TempDir, PathBuf) {
    tmux::enable_process_test_tmux_isolation();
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
        .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
        .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
        .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
        .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
        .args(["commit", "-m", "initial"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());

    (tmp, root)
}

fn bin_path() -> PathBuf {
    tmux::enable_process_test_tmux_isolation();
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

    // Implicit CWD discovery from INSIDE agy's worktree MUST resolve back to the root repo & shared DB!
    let agy_wt = ws.peer_main_worktree("agy");
    assert!(agy_wt.join("peerswarm.toml").is_file());
    let ws_from_wt = Workspace::discover_from_dir(&agy_wt).unwrap();
    assert_eq!(ws_from_wt.repo_root, root.canonicalize().unwrap());
    assert_eq!(ws_from_wt.db_path, ws.db_path);
}

#[test]
fn test_explicit_root_and_env_override_enclosing_peerswarm_state_and_idempotent_v6_migration() {
    let (_tmp, outer_root) = setup_temp_repo();
    let outer_ws = Workspace::discover(Some(&outer_root)).unwrap();
    state::init_workspace(&outer_ws, true).unwrap();
    let outer_conn = open_workspace_db(&outer_ws).unwrap();

    // Seed sentinel data in outer DB
    pm::create_item(
        &outer_conn,
        pm::CreateItemInput {
            title: "LIVE-OUTER-SENTINEL",
            body: "must never be touched by nested scratch --root",
            kind: "task",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("agy"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();

    // 1. Create a nested scratch root inside outer's `peerswarm.state/work/scratch/test-root`
    let nested_root = outer_ws.work_dir.join("scratch").join("test-root");
    std::fs::create_dir_all(&nested_root).unwrap();
    let nested_toml = std::fs::read_to_string(outer_root.join("peerswarm.toml"))
        .unwrap()
        .replace("name = \"demo\"", "name = \"scratch-nested\"");
    std::fs::write(nested_root.join("peerswarm.toml"), nested_toml).unwrap();

    // Explicit --root MUST resolve strictly to nested_root (never walk up to outer!)
    let nested_ws = Workspace::discover(Some(&nested_root)).unwrap();
    assert_eq!(nested_ws.repo_root, nested_root.canonicalize().unwrap());
    assert_eq!(nested_ws.config.project.name, "scratch-nested");
    assert_ne!(nested_ws.db_path, outer_ws.db_path);

    // Explicit PEERSWARM_ROOT env MUST also resolve strictly to nested_root!
    std::env::set_var("PEERSWARM_ROOT", &nested_root);
    let env_ws = Workspace::discover(None).unwrap();
    std::env::remove_var("PEERSWARM_ROOT");
    assert_eq!(env_ws.repo_root, nested_root.canonicalize().unwrap());
    assert_eq!(env_ws.db_path, nested_ws.db_path);

    // Initializing nested_ws creates its own DB and leaves outer DB completely untouched!
    state::init_workspace(&nested_ws, true).unwrap();
    assert!(nested_ws.db_path.is_file());
    let nested_conn = open_workspace_db(&nested_ws).unwrap();
    let nested_items = pm::list_items(&nested_conn, &pm::ItemFilter::default()).unwrap();
    assert!(nested_items.is_empty(), "nested scratch DB must be independent of outer DB");
    let outer_items = pm::list_items(&outer_conn, &pm::ItemFilter::default()).unwrap();
    assert_eq!(outer_items.len(), 1);
    assert_eq!(outer_items[0].title, "LIVE-OUTER-SENTINEL");

    // 2. Idempotent SQLite migration: downgrade schema_meta.version to '6' while v8 tables,
    //    llm_summaries columns, messages columns, and idx_messages_client_id ALREADY exist!
    {
        nested_conn
            .execute(
                "INSERT INTO llm_summaries (entity_type, entity_id, source_hash, short_title, summary, bullets_json, tags_json, next, source, stale, model, updated_at)
                 VALUES ('item', '1', 'h1', 'Keep me', 'Existing summary', '[\"b1\"]', '[\"t1\"]', 'next', 'src', 0, 'deepseek-v4-flash', '2026-11-29T12:00:00Z')",
                [],
            )
            .unwrap();
        nested_conn
            .execute(
                "INSERT INTO operator_read_marks (scope, peer, watermark, updated_at)
                 VALUES ('digest', '', 42, '2026-11-29T12:00:00Z')",
                [],
            )
            .unwrap();
        nested_conn
            .execute(
                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', '6')",
                [],
            )
            .unwrap();
        nested_conn.execute_batch("PRAGMA user_version = 6;").unwrap();
    }
    drop(nested_conn);

    // Re-opening via open_db MUST migrate cleanly with zero duplicate-column/index errors & preserve all rows!
    let reopened = peerswarm::db::open_db(&nested_ws.db_path).unwrap();
    let ver = peerswarm::db::get_meta(&reopened, "version").unwrap();
    assert_eq!(ver, peerswarm::db::SCHEMA_VERSION);
    let kept_title: String = reopened
        .query_row(
            "SELECT short_title FROM llm_summaries WHERE entity_type = 'item' AND entity_id = '1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kept_title, "Keep me");
    let kept_wm: i64 = reopened
        .query_row(
            "SELECT watermark FROM operator_read_marks WHERE scope = 'digest'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kept_wm, 42);
    // Verify Council #36 column `jobs.remote_units_dir` is present after migrating from v6
    let has_remote_units_dir: bool = {
        let mut stmt = reopened.prepare("PRAGMA table_info(jobs)").unwrap();
        let cols: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .filter_map(|r| r.ok())
            .collect();
        cols.iter().any(|c| c == "remote_units_dir")
    };
    assert!(
        has_remote_units_dir,
        "jobs.remote_units_dir must exist after idempotent v6 migration"
    );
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
    assert!(!mg.closes_item);
    assert_eq!(pm::get_item(&conn, it1.id).unwrap().status, "review");

    merge::claim_merge(&conn, mg.id, "agy").unwrap();
    merge::set_merge_status(&conn, mg.id, "merged", "agy", Some("clean ff"), None, Some(42)).unwrap();
    let partial_item = pm::get_item(&conn, it1.id).unwrap();
    assert_eq!(partial_item.status, "in_progress");
    assert_eq!(partial_item.gh_pr_number, Some(42));

    let closing_mg = merge::enqueue_merge_with_options(
        &conn,
        Some(it1.id),
        "work/codex/mla-decode-final",
        "dev",
        Some("feedface"),
        "codex",
        "standard",
        None,
        true,
        "final MLA decode landing",
        None,
    )
    .unwrap();
    assert!(closing_mg.closes_item);
    assert_eq!(pm::get_item(&conn, it1.id).unwrap().status, "review");
    merge::claim_merge(&conn, closing_mg.id, "agy").unwrap();
    merge::set_merge_status(&conn, closing_mg.id, "merged", "agy", Some("final ff"), None, Some(43)).unwrap();
    let done_item = pm::get_item(&conn, it1.id).unwrap();
    assert_eq!(done_item.status, "done");
    assert_eq!(done_item.gh_pr_number, Some(43));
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
    // Verify waiter_pid was registered and peer shows status=waiting (isolated scratch socket!)
    let _tmux_guard = tmux::ScopedTestTmuxSocket::new().unwrap();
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
    // Ordinary mail/issue IDs, counts, and health summaries are not errors.
    for screen in [
        "Acked #429 (#238 pin-bump-1-f4-gate-r2).\n❯ \n",
        "Added item #503; 429 tests passed.\n❯ \n",
        "agy [master] status=rate_limited inbox=2\n❯ \n",
        "Review found rate limited requests are handled by the client.\n❯ \n",
    ] {
        let (status, diagnostic) = tmux::classify_screen("agy", screen);
        assert_eq!(status, "idle", "{screen:?}: {diagnostic:?}");
    }
    for screen in [
        "HTTP 429 Too Many Requests\n",
        "API Error: 429\n",
        "Error: Eligibility check failed: UNAVAILABLE (code 503)\n",
        "Error: rate limit exceeded\n",
        "Rate limited. Please retry later.\n",
        "You've hit your rate limit. Please retry later.\n",
        r#"API Error: {"code":429,"message":"retry later"}"#,
        "⚠ The model is at capacity\n",
    ] {
        let (status, diagnostic) = tmux::classify_screen("agy", screen);
        assert_eq!(status, "rate_limited", "{screen:?}: {diagnostic:?}");
    }
    assert_eq!(
        tmux::classify_screen("codex", "API Error: usage_limit_reached resets_in_seconds=259200\n").0,
        "quota_exhausted"
    );
    assert_eq!(
        tmux::classify_screen("claude", "You've hit your weekly limit. Please try again later.\n").0,
        "quota_exhausted"
    );
    // An ordinary answer must never mark a healthy account exhausted. This
    // includes the live Colab discussion that tripped Claude's quota breaker.
    for cli in ["claude", "agy", "codex"] {
        for prose in [
            "The live code has the per-job spending limit, the 2-hour time limit.",
            "Credit balance and spending cap are shown in the dashboard.",
            "The review covers authentication failed and invalid_api_key errors.",
            "The API returns usage_limit_reached when the limit is reached.",
            "❯ Please log in to test the new onboarding copy.",
            "Error: Colab per-job spending limit configuration is missing.",
            "Quoted provider message: You've hit your weekly limit.",
            "• usage_limit_reached tripped the breaker in our earlier test.",
            "● Authentication failed in test #4; fixed.",
            "The code returns a structured error:\n  insufficient_quota",
            "The current budget limit is displayed here.",
            "  {\"error\":{\"type\":\"usage_limit_reached\"}},",
            "  {\"error\":{\"code\":\"insufficient_quota\"}}) now misses the matcher",
            "• {\"error\":{\"type\":\"usage_limit_reached\"}}",
        ] {
            let screen = format!("{prose}\n❯ \n");
            let (status, diag, evidence) = tmux::classify_screen_with_evidence(cli, &screen);
            assert_eq!(status, "idle", "{screen:?}: {diag:?}");
            assert!(evidence.is_none(), "{screen:?}: {evidence:?}");
        }
    }
    // Preserve explicit provider failures, including structured API errors,
    // and their exact diagnostic-line evidence.
    for line in [
        "You've hit your limit · resets 10pm",
        "You have reached your weekly limit for this plan.",
        "⚠ Spending limit exceeded",
        "Your credit balance is too low to access the API.",
        "Billing hard limit reached",
        "API Error: {\"error\":{\"code\":\"insufficient_quota\"}}",
        "API Error: 401 invalid_api_key",
        "✗ API Error (400): {\"error\":{\"type\":\"invalid_api_key\"}}",
        "HTTP 429: {\"error\":{\"type\":\"usage_limit_reached\"}}",
        "unexpected status 429 Too Many Requests: {\"error\":{\"type\":\"usage_limit_reached\"}}",
        "{\"error\":{\"code\":\"insufficient_quota\"}}",
        "API Error: 429 RESOURCE_EXHAUSTED",
        "You have exhausted your capacity",
        "You exceeded your current quota",
        "Weekly limit: 0% left",
        "Weekly limit · 0% left",
        "Usage limit: reached",
        "Quota: exceeded",
        "│ You've hit your weekly limit │",
        "⎿  Authentication failed",
        "Please sign in to continue",
    ] {
        let (status, diag, evidence) = tmux::classify_screen_with_evidence("claude", line);
        assert_eq!(status, "quota_exhausted", "{line:?}: {diag:?}");
        assert_eq!(evidence.as_deref(), Some(line));
    }
    assert_eq!(
        tmux::classify_screen("claude", "⠋ Thinking... (esc to interrupt)\n").0,
        "busy"
    );

    // Claude built-in safety confirmation modal (contains "Esc to cancel" in footer, must classify as "asking", NOT "busy")
    let claude_rm_prompt = "\
╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌
 │ Dangerous rm operation on possibly-empty variable path: \"$S/$f\" in `rm --
 │ \"$S/$f\"` (rewrite it as \"${S:?}/${f:?}\" or use a literal path)
 Do you want to proceed?
 ❯ 1. Yes
   2. No
 ↑ 11 more lines
 Esc to cancel · Tab to amend · ctrl+x ctrl+k twice to stop background agents
─────────────────────────────────────────────────────────────── cuteafd-claude ─
";
    let (st_rm, _, ev_rm) = tmux::classify_screen_with_evidence("claude", claude_rm_prompt);
    assert_eq!(st_rm, "asking");
    let ev_rm = ev_rm.expect("rm prompt should record status_evidence");
    assert!(
        ev_rm.contains("Dangerous rm operation"),
        "expected warning reason in evidence, got: {ev_rm}"
    );

    // Claude `--add-dir` trust modal (contains "Enter to confirm · Esc to cancel", must classify as "asking", NOT "busy")
    let claude_add_dir = "\
────────────────────────────────────────────────────────────────────────────────
 Adding a new directory:
 /home/tj/Developer/GPTQModel
 This session hasn't worked here before. Is this a directory you created or one
 you trust?
 Security guide
 ❯ No, exit
   Yes, add it
 Enter to confirm · Esc to cancel
";
    let (st_dir, _, ev_dir) = tmux::classify_screen_with_evidence("claude", claude_add_dir);
    assert_eq!(st_dir, "asking");
    assert_eq!(
        ev_dir.as_deref(),
        Some("Adding a new directory: /home/tj/Developer/GPTQModel")
    );

    // Server-backed dismissal supports `asking` and hashes distinct prompts separately
    let h_rm = tmux::compute_status_evidence_hash(Some(&ev_rm));
    let h_dir = tmux::compute_status_evidence_hash(ev_dir.as_deref());
    assert_ne!(h_rm, h_dir);
    assert!(tmux::is_peer_status_dismissed(
        "asking",
        h_rm.as_deref(),
        Some("asking"),
        h_rm.as_deref()
    ));
    assert!(!tmux::is_peer_status_dismissed(
        "asking",
        h_dir.as_deref(),
        Some("asking"),
        h_rm.as_deref()
    ));

    // Anti-false-positive: prose mentioning "Do you want to proceed?" above normal idle or busy prompts
    let agy_busy_prose = "Note: Claude asks 'Do you want to proceed?' on rm.\n⣟ Running command... 2s\n>\nesc to cancel   Gemini 4 Neon · high\n";
    assert_eq!(tmux::classify_screen("agy", agy_busy_prose).0, "busy");
    let claude_idle_prose = "Fixed classifier for 'Do you want to proceed?' prompts.\n❯ \nbypass permissions on (shift+tab to cycle)\n";
    assert_eq!(tmux::classify_screen("claude", claude_idle_prose).0, "idle");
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

    // Direct library refusal check: EVERY `--apply` form refuses BEFORE deleting, Docker, or SSH,
    // and NEVER advises `worktree remove` (Review #167 B1).
    for opts in [
        gc::GcOptions {
            apply: true,
            clean_targets: true,
            clean_merged_worktrees: false,
            stale_builds_days: None,
            include_remotes: false,
        },
        gc::GcOptions {
            apply: true,
            clean_targets: true,
            clean_merged_worktrees: false,
            stale_builds_days: None,
            include_remotes: true,
        },
        gc::GcOptions {
            apply: true,
            clean_targets: false,
            clean_merged_worktrees: false,
            stale_builds_days: None,
            include_remotes: true,
        },
        gc::GcOptions {
            apply: true,
            clean_targets: false,
            clean_merged_worktrees: true,
            stale_builds_days: None,
            include_remotes: false,
        },
        gc::GcOptions {
            apply: true,
            clean_targets: false,
            clean_merged_worktrees: false,
            stale_builds_days: Some(0),
            include_remotes: false,
        },
        gc::GcOptions {
            apply: true,
            clean_targets: false,
            clean_merged_worktrees: false,
            stale_builds_days: None,
            include_remotes: false,
        },
    ] {
        let err = gc::run_gc(&ws, &conn, &opts)
            .expect_err("gc --apply must fail closed under Item #57 safe-stop");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("disabled")
                && msg.contains("tracked-GC redesign")
                && !msg.contains("worktree remove"),
            "unexpected safe-stop error message (B1 forbids recommending worktree remove): {msg}"
        );
    }
    assert!(fake_target.exists(), "safe-stop must leave target intact");
    assert!(wt_path.exists(), "safe-stop must leave worktree intact");
    assert!(ws.peer_main_worktree("agy").is_dir());
    assert!(ws.peer_main_worktree("claude").is_dir());
    assert!(ws.peer_main_worktree("codex").is_dir());

    // Review #167 (I4): Put recording fake `ssh` AND fake `docker` FIRST on PATH so CLI tests
    // never touch real Docker or SSH and prove zero calls occur before refusal!
    let sentinel_dir = tempfile::TempDir::new().unwrap();
    let ssh_marker = sentinel_dir.path().join("ssh-calls.log");
    let docker_marker = sentinel_dir.path().join("docker-calls.log");
    let fake_ssh = sentinel_dir.path().join("ssh");
    let fake_docker = sentinel_dir.path().join("docker");
    std::fs::write(
        &fake_ssh,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\nexit 99\n",
            ssh_marker.display()
        ),
    )
    .unwrap();
    std::fs::write(
        &fake_docker,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\nexit 0\n",
            docker_marker.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&fake_docker, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let sentinel_path = format!(
        "{}:{}",
        sentinel_dir.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    // Append a configured remote host with watch_paths to peerswarm.toml
    let toml_path = root.join("peerswarm.toml");
    let mut toml_txt = std::fs::read_to_string(&toml_path).unwrap();
    toml_txt.push_str(
        "\n[[remote_hosts]]\nhost = \"maxq\"\nrole = \"worker\"\nwatch_paths = [\"~/.cache/cuteafd/builds\", \"~/Developer/cuteafd/peerswarm.state\"]\n",
    );
    std::fs::write(&toml_path, toml_txt).unwrap();

    let bin = bin_path();

    // Test EVERY CLI `--apply` form: bare, `--targets`, `--merged-worktrees`, `--stale-builds-days`,
    // `--remotes` alone, and `--targets --remotes` — ALL must refuse BEFORE Docker or SSH!
    for gc_args in [
        vec!["gc", "--apply"],
        vec!["gc", "--targets", "--apply"],
        vec!["gc", "--merged-worktrees", "--apply"],
        vec!["gc", "--stale-builds-days", "0", "--apply"],
        vec!["gc", "--remotes", "--apply"],
        vec!["gc", "--targets", "--remotes", "--apply"],
    ] {
        let _ = std::fs::remove_file(&ssh_marker);
        let _ = std::fs::remove_file(&docker_marker);
        let cli_apply = Command::new(&bin)
            .env("PATH", &sentinel_path)
            .env("PEERSWARM_STATE_DIR", &ws.state_dir)
            .env_remove("PEERSWARM_ROOT")
            .env_remove("PEERSWARM_HOST_ROLE")
            .arg("--root")
            .arg(&root)
            .args(&gc_args)
            .output()
            .unwrap();
        assert!(
            !cli_apply.status.success(),
            "CLI {:?} must exit non-zero under safe-stop",
            gc_args
        );
        let stderr = String::from_utf8_lossy(&cli_apply.stderr);
        assert!(
            stderr.contains("tracked-GC redesign")
                && stderr.contains("no Docker or SSH commands were executed")
                && !stderr.contains("worktree remove"),
            "CLI {:?} unexpected safe-stop stderr: {stderr}",
            gc_args
        );
        assert!(
            !ssh_marker.exists(),
            "CLI {:?} MUST refuse BEFORE invoking ssh!",
            gc_args
        );
        assert!(
            !docker_marker.exists(),
            "CLI {:?} MUST refuse BEFORE invoking docker!",
            gc_args
        );
    }
    assert!(fake_target.exists(), "local target must remain untouched");
    assert!(wt_path.exists(), "merged worktree must remain untouched");

    // Review #167 (I1): Refusal MUST happen BEFORE opening or creating `peerswarm.db`!
    let (_fresh_tmp, fresh_root) = setup_temp_repo();
    let fresh_db = fresh_root.join("peerswarm.state/work/peerswarm.db");
    assert!(!fresh_db.exists());
    let _ = std::fs::remove_file(&ssh_marker);
    let _ = std::fs::remove_file(&docker_marker);
    let fresh_apply = Command::new(&bin)
        .env("PATH", &sentinel_path)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_STATE_DIR")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args(["--root", fresh_root.to_str().unwrap(), "gc", "--apply"])
        .output()
        .unwrap();
    assert!(!fresh_apply.status.success());
    assert!(
        !fresh_db.exists(),
        "I1: `gc --apply` MUST refuse BEFORE creating peerswarm.db!"
    );
    assert!(!ssh_marker.exists() && !docker_marker.exists());

    // Review #167 (I2 + I3): Bare dry-run preview uses `GIT_OPTIONAL_LOCKS=0` (never rewrites
    // `.git/index`), uses fake docker on PATH, lists candidates with updated wording (never
    // `WOULD DELETE`), and leaves all files untouched.
    let index_path = root.join(".git/index");
    let index_before = std::fs::read(&index_path).unwrap();
    let index_mtime_before = std::fs::metadata(&index_path).unwrap().modified().unwrap();
    let _ = std::fs::remove_file(&ssh_marker);
    let _ = std::fs::remove_file(&docker_marker);
    let cli_dry_local = Command::new(&bin)
        .env("PATH", &sentinel_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args(["--root", root.to_str().unwrap(), "gc", "--targets", "--merged-worktrees"])
        .output()
        .unwrap();
    assert!(
        cli_dry_local.status.success(),
        "CLI dry-run `gc` should succeed: {}",
        String::from_utf8_lossy(&cli_dry_local.stderr)
    );
    let dry_local_out = String::from_utf8_lossy(&cli_dry_local.stdout);
    assert!(
        dry_local_out.contains("CANDIDATE (dry-run only; --apply disabled)")
            && dry_local_out.contains("rust_target")
            && dry_local_out.contains("merged_worktree")
            && !dry_local_out.contains("WOULD DELETE")
            && !dry_local_out.contains("Re-run with `--apply`"),
        "I3: dry-run output must use updated candidate wording and never prompt --apply:\n{dry_local_out}"
    );
    assert_eq!(
        std::fs::read(&index_path).unwrap(),
        index_before,
        "I2: dry-run GC must not rewrite .git/index"
    );
    assert_eq!(
        std::fs::metadata(&index_path).unwrap().modified().unwrap(),
        index_mtime_before,
        "I2: dry-run GC must not touch .git/index mtime"
    );
    assert!(!ssh_marker.exists(), "local dry-run must not invoke ssh");
    assert!(fake_target.exists() && wt_path.exists());

    // `--remotes` dry-run alone makes ZERO ssh calls AND ZERO docker calls!
    let _ = std::fs::remove_file(&ssh_marker);
    let _ = std::fs::remove_file(&docker_marker);
    let cli_dry_remotes = Command::new(&bin)
        .env("PATH", &sentinel_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args(["--root", root.to_str().unwrap(), "gc", "--remotes"])
        .output()
        .unwrap();
    assert!(
        cli_dry_remotes.status.success(),
        "CLI dry-run `gc --remotes` should succeed: {}",
        String::from_utf8_lossy(&cli_dry_remotes.stderr)
    );
    let dry_rem_stdout = String::from_utf8_lossy(&cli_dry_remotes.stdout);
    assert!(
        dry_rem_stdout.contains("remote not scanned, no SSH executed")
            && !dry_rem_stdout.contains("Re-run with `--apply`"),
        "dry-run must report remote disabled honestly and not prompt --apply:\n{dry_rem_stdout}"
    );
    assert!(!ssh_marker.exists(), "dry-run `gc --remotes` must not invoke ssh");
    assert!(!docker_marker.exists(), "dry-run `gc --remotes` alone must not invoke docker");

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
    assert!(
        tmux::tmux_available(),
        "tmux binary is required on PATH for real-tmux integration tests; refusing silent pass"
    );
    let mut tmux_guard = tmux::ScopedTestTmuxSocket::new().unwrap();
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    let sess_name = format!("ps-it-{}", std::process::id());
    tmux_guard
        .preflight_start_scratch_server("ps-it-sentinel")
        .expect("scratch tmux server preflight must succeed before launch_peers");
    tmux_guard.track_session(&sess_name);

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
    assert!(
        tmux::tmux_available(),
        "tmux binary is required on PATH for real-tmux watchdog test; refusing silent pass"
    );
    let mut tmux_guard = tmux::ScopedTestTmuxSocket::new().unwrap();

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    let sess_name = format!("ps-wdog-{}", std::process::id());
    tmux_guard
        .preflight_start_scratch_server("ps-wdog-sentinel")
        .expect("scratch tmux server preflight must succeed before launch_peers");
    tmux_guard.track_session(&sess_name);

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

    // Use a neutral task/standard context on Codex: no affinity/master/review
    // penalty, zero WIP, and only the +6 ready-now health bonus outside budget.
    let reset = (chrono::Utc::now() + chrono::Duration::days(3)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    usage::set_account_quota(&conn, "codex", "default", Some(65.0), None, Some(reset)).unwrap();
    conn.execute("UPDATE peers SET status='idle', breaker_state='closed' WHERE id='codex'", []).unwrap();
    let budget = usage::compute_budget_report(&ws, &conn).unwrap();
    let b = budget.peers.iter().find(|b| b.peer_id == "codex").unwrap();
    let bias = b.execution_bias;
    assert_eq!(bias.routing_weight, b.routing_weight);
    assert_eq!(bias.total_score, bias.base_score + bias.pace_bonus + bias.standby_bonus);
    assert_eq!(bias.neutral_score, 50.0);
    let advice = schedule::recommend_peer(&ws, &conn, "task", "standard", None, true).unwrap();
    let candidate = advice.candidates.iter().find(|c| c.peer_id == "codex").unwrap();
    assert!(candidate.eligible);
    assert_eq!(candidate.active_wip, 0);
    assert_eq!(candidate.score, ((bias.total_score + 6.0) * 10.0).round() / 10.0);
    let snapshot = serde_json::to_value(&budget).unwrap();
    let row = snapshot["peers"].as_array().unwrap().iter().find(|p| p["peer_id"] == "codex").unwrap();
    assert_eq!(row["execution_bias"]["total_score"], bias.total_score);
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
            lane: None,
            colab: None,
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
            retried_from_job_id: None,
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
            lane: None,
            colab: None,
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
            retried_from_job_id: None,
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
    assert!(usage::parse_status_bar_usage("codex", "Review: weekly 0% left\n› \n", now).is_none());
    assert!(usage::parse_status_bar_usage("claude", claude_raw, now).is_none());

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
    assert_eq!(cl_a.execution_bias.standby_bonus, 8.0);

    // Scenario B: tpurtell drops to 2% -> FAILOVER_READY, candidate is vimoin
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(2.0), None, Some(future_reset.clone())).unwrap();
    let rep_b = usage::compute_budget_report(&ws, &conn).unwrap();
    let cl_b = rep_b.peers.iter().find(|p| p.peer_id == "claude").unwrap();
    assert_eq!(cl_b.routing_status, "FAILOVER_READY");

    let list_b = accounts::list_accounts(&conn, Some("claude")).unwrap();
    let cand = accounts::pick_failover_candidate(&list_b, 3.0, 1800, Utc::now()).unwrap();
    assert_eq!(cand.account_id, "vimoin");

    // Switch to vimoin, mark tpurtell exhausted, put vimoin at 18% -> NOW MODERATE (last account <= 20%)!
    let _tmux_guard = tmux::ScopedTestTmuxSocket::new().unwrap();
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

    // An arbitrary health diagnostic (even a correctly classified blocked
    // pane) cannot authorize a persistent account flag, notice or switch.
    usage::set_account_quota(&conn, "claude", "vimoin", Some(87.0), None, Some(future_reset.clone())).unwrap();
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(80.0), None, Some(future_reset.clone())).unwrap();
    usage::evaluate_budget_notices(&ws, &conn).unwrap();
    conn.execute("UPDATE peers SET status='quota_exhausted' WHERE id='claude'", []).unwrap();
    assert!(accounts::evaluate_auto_failover(&ws, &conn).unwrap().is_empty());
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().iter().all(|n| n.transition != "exhausted"));
    assert!(!accounts::list_accounts(&conn, Some("claude")).unwrap().into_iter().find(|a| a.is_active).unwrap().exhausted);

    // Legacy flag cleanup: trusted matching positive reading is retained,
    // true numeric depletion is not cleared, metadata is not made newer.
    let observed: String = conn.query_row("SELECT MAX(created_at) FROM usage_snapshots WHERE peer_id='claude' AND account_id='vimoin'", [], |r| r.get(0)).unwrap();
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(0.0), None, Some(future_reset.clone())).unwrap();
    let flag_time = (Utc::now() + ChronoDuration::seconds(1)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    conn.execute("UPDATE accounts SET exhausted=1, exhausted_at=?1, last_checked_at=?1 WHERE peer_id='claude' AND account_id='vimoin'", [&flag_time]).unwrap();
    assert_eq!(accounts::reconcile_legacy_quota_flags(&conn).unwrap(), 1);
    assert_eq!(accounts::reconcile_legacy_quota_flags(&conn).unwrap(), 0);
    let list = accounts::list_accounts(&conn, Some("claude")).unwrap();
    let active = list.iter().find(|a| a.is_active).unwrap();
    assert!(!active.exhausted);
    assert_eq!(active.last_checked_at.as_deref(), Some(observed.as_str()));
    assert!(list.iter().find(|a| !a.is_active).unwrap().exhausted);

    // Real depletion + healthy standby still cannot kill an active subagent.
    usage::set_account_quota(&conn, "claude", "vimoin", Some(0.0), None, Some(future_reset.clone())).unwrap();
    usage::set_account_quota(&conn, "claude", "tpurtell", Some(80.0), None, Some(future_reset.clone())).unwrap();
    for _ in 0..3 {
        assert_eq!(accounts::reconcile_legacy_quota_flags(&conn).unwrap(), 0);
        assert!(accounts::list_accounts(&conn, Some("claude")).unwrap().into_iter().find(|a| a.is_active).unwrap().exhausted);
    }
    let mut guard = tmux::ScopedTestTmuxSocket::new().unwrap();
    guard.preflight_start_scratch_server("quota-sentinel").unwrap();
    let (session, window) = ws.tmux_session_for("claude");
    guard.track_session(&session);
    let mut launch = Command::new("tmux");
    launch.arg("-S").arg(guard.socket_path()).args(["new-session", "-d", "-s", &session]);
    if let Some(window) = &window { launch.args(["-n", window]); }
    assert!(launch.arg("printf 'You have reached your weekly limit.\n2 background tasks\n❯ '; sleep 30").status().unwrap().success());
    thread::sleep(Duration::from_millis(300));
    conn.execute("INSERT INTO subagents(id,peer_id,status,started_at,last_seen_at) VALUES('quota-fixture','claude','running',?1,?1)", [&flag_time]).unwrap();
    assert!(accounts::evaluate_auto_failover(&ws, &conn).unwrap().is_empty());
    assert!(accounts::evaluate_auto_failover(&ws, &conn).unwrap().is_empty());
    assert_eq!(accounts::active_account_id(&conn, "claude").unwrap(), "vimoin");
    let alerts: i64 = conn.query_row("SELECT COUNT(*) FROM events WHERE kind='account.failover_deferred'", [], |r| r.get(0)).unwrap();
    assert_eq!(alerts, 1);
    let chat_alerts: i64 = conn.query_row("SELECT COUNT(*) FROM messages WHERE kind='chat' AND to_peer='operator' AND subject='Account failover deferred; active work protected'", [], |r| r.get(0)).unwrap();
    assert_eq!(chat_alerts, 1);
    let duplicate_asks: i64 = conn.query_row("SELECT COUNT(*) FROM operator_asks WHERE subject='Account failover deferred; active work protected'", [], |r| r.get(0)).unwrap();
    assert_eq!(duplicate_asks, 0);

    // Positive control: once the same real depletion is accompanied by a
    // complete work-free idle footer, automatic switching still works. Use
    // only a fixture executable on the isolated socket, never a real CLI.
    conn.execute("DELETE FROM subagents WHERE id='quota-fixture'", []).unwrap();
    let target = ws.tmux_target_for("claude");
    assert!(Command::new("tmux").arg("-S").arg(guard.socket_path())
        .args(["respawn-pane", "-k", "-t", &target, "printf '❯ \\n⏵⏵ bypass permissions on · ⧉ 8\\n'; sleep 30"])
        .status().unwrap().success());
    thread::sleep(Duration::from_millis(300));
    let fake = root.join("quota-switch-fixture.sh");
    std::fs::write(&fake, "#!/bin/bash\nprintf 'fixture account switch completed\\n'\nsleep 30\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut safe_ws = ws.clone();
    safe_ws.config.peers.get_mut("claude").unwrap().executable=Some(fake.display().to_string());
    let switched = accounts::evaluate_auto_failover(&safe_ws, &conn).unwrap();
    assert_eq!(switched.len(), 1);
    assert!(switched[0].relaunched);
    assert_eq!(accounts::active_account_id(&conn, "claude").unwrap(), "tpurtell");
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

    // 2. GET /api/snapshot requires auth (§8.4 shape (a)) and returns valid JSON with our mail & peers
    let unauth_snap = http_req("GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(unauth_snap.starts_with("HTTP/1.1 401 Unauthorized"));
    let keys_art = peerswarm::push::ensure_operator_keys(&ws).unwrap();
    let snap_resp = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys_art.operator_token
    ));
    assert!(snap_resp.starts_with("HTTP/1.1 200 OK"));
    let (_, snap_body) = snap_resp.split_once("\r\n\r\n").unwrap();
    let snap_v: serde_json::Value = serde_json::from_str(snap_body).unwrap();
    assert_eq!(snap_v["project"], "demo");
    assert_eq!(snap_v["mail"][0]["subject"], "Dashboard test packet");

    // 3. GET /api/replay returns chronological frames
    let rep_resp = http_req(&format!(
        "GET /api/replay?hours=6 HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys_art.operator_token
    ));
    assert!(rep_resp.starts_with("HTTP/1.1 200 OK"));
    let (_, rep_body) = rep_resp.split_once("\r\n\r\n").unwrap();
    let rep_v: serde_json::Value = serde_json::from_str(rep_body).unwrap();
    assert!(rep_v["frames"].as_array().unwrap().iter().any(|f| f["category"] == "mail"));

    // 4. GET /api/artifact requires operator auth, returns valid file & blocks path traversal
    let unauth_art = http_req(&format!(
        "GET /api/artifact?path={} HTTP/1.1\r\nHost: localhost\r\n\r\n",
        art.rel_path
    ));
    assert!(unauth_art.starts_with("HTTP/1.1 401 Unauthorized"));
    let ok_art = http_req(&format!(
        "GET /api/artifact?path={} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        art.rel_path, keys_art.operator_token
    ));
    assert!(ok_art.starts_with("HTTP/1.1 200 OK"));
    assert!(ok_art.contains("artifact body ok"));
    let bad_art = http_req(&format!(
        "GET /api/artifact?path=../../etc/passwd HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys_art.operator_token
    ));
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
    let snap2_resp = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys_art.operator_token
    ));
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
            engine: "auto",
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
            engine: "auto",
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
            engine: "auto",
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
            engine: "auto",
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
            engine: "auto",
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
    assert!(Command::new("git")
        .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
        .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
        .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
        .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
        .args(["commit", "-m", "init"])
        .current_dir(&fork_dir)
        .status()
        .unwrap()
        .success());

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

if [[ "$REMOTE_CMD" == *"PEERSWARM_WORKER_COMPAT_PROBE"* ]]; then
    printf 'COMPAT host=%s\n' "$HOST" >> "$MOCK_DIR/compat_calls.log"
    if [ -f "$MOCK_DIR/partitioned" ] || [ -f "$MOCK_DIR/partitioned_$HOST" ]; then
        echo "ssh: connect to host $HOST: Connection timed out" >&2
        exit 255
    fi
    if [ -f "$MOCK_DIR/worker_compat_fail" ]; then
        echo "error: unrecognized subcommand 'worker-compat'" >&2
        exit 2
    fi
    if [ -f "$MOCK_DIR/worker_compat_json" ]; then
        cat "$MOCK_DIR/worker_compat_json"
        exit 0
    fi
    echo '{{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"mock-compat"}}'
    exit 0
fi

printf 'CALL host=%s cmd=%s\n' "$HOST" "$REMOTE_CMD" >> "$MOCK_DIR/ssh_calls.log"

if [ -f "$MOCK_DIR/hang_host_$HOST" ]; then
    i=0
    while [ -d "$MOCK_DIR" ] && [ -f "$MOCK_DIR/hang_host_$HOST" ] && [ "$i" -lt 100 ]; do
        sleep 0.1
        i=$((i + 1))
    done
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
        i=0
        while [ -d "$MOCK_DIR" ] && [ ! -f "$MOCK_DIR/release_delayed_sshd" ] && [ "$i" -lt 400 ]; do
            sleep 0.05
            i=$((i + 1))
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
        i=0
        while [ -d "$MOCK_DIR" ] && [ ! -f "$MOCK_DIR/release_remote" ] && [ ! -f "$MOCK_DIR/remote_stop_requested" ] && [ "$i" -lt 400 ]; do
            sleep 0.05
            i=$((i + 1))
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
            lane: None,
            colab: None,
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
            retried_from_job_id: None,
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
            lane: None,
            colab: None,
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
            retried_from_job_id: None,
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
        // Without a user systemd bus (e.g., `setsid` fallback inside sandboxed test runs),
        // `resource exec` and `_remote-exec` place descendants in child process groups within the
        // supervisor's private `setsid` session (`sid == rec.pid`). Kill the entire private session
        // to match `KillMode=control-group` so orphaned mock `ssh` does not keep holding `launch.lock`.
        #[cfg(target_os = "linux")]
        {
            let target_sid = pid as i32;
            let my_pid = std::process::id() as i32;
            let my_sid = unsafe { libc::getsid(0) };
            if target_sid > 0 && target_sid != my_pid && target_sid != my_sid {
                let kill_dl = Instant::now() + Duration::from_secs(3);
                while Instant::now() < kill_dl {
                    let mut found_alive = false;
                    if let Ok(entries) = std::fs::read_dir("/proc") {
                        for entry in entries.flatten() {
                            let Ok(p) = entry.file_name().to_string_lossy().parse::<i32>() else {
                                continue;
                            };
                            if p <= 0 || p == my_pid {
                                continue;
                            }
                            let Ok(stat) = std::fs::read_to_string(format!("/proc/{p}/stat")) else {
                                continue;
                            };
                            let Some(close) = stat.rfind(')') else {
                                continue;
                            };
                            let Some(rest) = stat.get(close + 2..) else {
                                continue;
                            };
                            let mut fields = rest.split_whitespace();
                            let state = fields.next().and_then(|s| s.chars().next()).unwrap_or('?');
                            let _ppid = fields.next();
                            let _pgrp = fields.next();
                            let sid = fields.next().and_then(|s| s.parse::<i32>().ok());
                            if sid == Some(target_sid) && state != 'Z' && state != 'X' {
                                found_alive = true;
                                unsafe {
                                    libc::kill(p, libc::SIGKILL);
                                }
                            }
                        }
                    }
                    if !found_alive {
                        break;
                    }
                    thread::sleep(Duration::from_millis(50));
                }
            }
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
    // Run the crashed-`starting` refresh via a child CLI with a test-local `systemctl` shim so this
    // check remains deterministic even in sandboxes without a live user systemd bus (where a
    // `starting` row with `pid = NULL` otherwise stays fail-closed `Unknown`).
    let fake_systemd_bin = root.join("fake-systemd-bin");
    std::fs::create_dir_all(&fake_systemd_bin).unwrap();
    let fake_systemctl = fake_systemd_bin.join("systemctl");
    std::fs::write(
        &fake_systemctl,
        "#!/usr/bin/env bash\nif [ \"${1:-}\" = \"--user\" ] && [ \"${2:-}\" = \"is-system-running\" ]; then\n  echo running\n  exit 0\nfi\nif [ \"${1:-}\" = \"--user\" ] && [ \"${2:-}\" = \"show\" ]; then\n  printf 'LoadState=not-found\\nActiveState=inactive\\nMainPID=0\\nExecMainStatus=0\\n'\n  exit 0\nfi\nexit 1\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_systemctl, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let fake_systemd_path = format!("{}:{mock_path}", fake_systemd_bin.display());
    let refresh_cs = Command::new(&bin)
        .env("PATH", &fake_systemd_path)
        .args(["--root", root.to_str().unwrap(), "job", "list", "--all"])
        .output()
        .unwrap();
    assert!(
        refresh_cs.status.success(),
        "job list refresh for crashed `starting` row failed: stdout={} stderr={}",
        String::from_utf8_lossy(&refresh_cs.stdout),
        String::from_utf8_lossy(&refresh_cs.stderr)
    );
    let cs_rec = jobs::get_job(&conn, cs_id).unwrap();
    assert_eq!(
        cs_rec.status, "failed",
        "crashed `starting` row must recover to terminal failed"
    );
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

    // Start real `peerswarm serve` collector with mock PATH + tmux isolation + process-group guard
    let mut serve_cmd = Command::new(&bin);
    serve_cmd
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
        .stderr(std::process::Stdio::null());
    tmux::ScopedTestTmuxSocket::block_tmux_in_child_cmd(&mut serve_cmd);
    let mut serve_child = ChildGroupGuard::spawn(&mut serve_cmd);

    let recov_dl = Instant::now() + Duration::from_secs(10);
    loop {
        if jobs::get_job(&conn, cr_id).unwrap().status == "succeeded"
            && query_resource_entry(&ws, &mut conn, "seed-a").held_slots == 0
        {
            break;
        }
        if Instant::now() >= recov_dl {
            serve_child.terminate_and_wait();
            panic!(
                "collector failed to auto-reconcile fenced job #{cr_id}: job={:?} res={:?}",
                jobs::get_job(&conn, cr_id).unwrap(),
                query_resource_entry(&ws, &mut conn, "seed-a")
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    serve_child.terminate_and_wait();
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
    let mut serve_cmd = Command::new(&bin);
    serve_cmd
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
        .stderr(std::process::Stdio::null());
    tmux::ScopedTestTmuxSocket::block_tmux_in_child_cmd(&mut serve_cmd);
    let mut serve_child = ChildGroupGuard::spawn(&mut serve_cmd);

    let recov_dl = Instant::now() + Duration::from_secs(6);
    loop {
        if jobs::get_job(&conn, ho_id).unwrap().status == "succeeded"
            && query_resource_entry(&ws, &mut conn, "seed-a").held_slots == 0
        {
            break;
        }
        if Instant::now() >= recov_dl {
            serve_child.terminate_and_wait();
            panic!(
                "dead host seed-b starved healthy orphan seed-a! ho={:?} res_a={:?}",
                jobs::get_job(&conn, ho_id).unwrap(),
                query_resource_entry(&ws, &mut conn, "seed-a")
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    serve_child.terminate_and_wait();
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

#[test]
fn test_dashboard_v2_summaries_health_and_priority_queue() {
    use peerswarm::{db, merge, operator, pm, review, server, summarizer};

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Seed entities across all new summaries.v2 types: open ask, failed job, peer pane,
    // review with report, merge, enriched item with blocker, thread (>=3 msgs), chat (>8 msgs).
    let blocker_item = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Publish placement inputs",
            body: "Needed before duel re-run",
            kind: "task",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("agy"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    let main_item = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Re-run K2 duel",
            body: "Waiting on placement inputs",
            kind: "perf",
            priority: "p1",
            tier: "premium",
            milestone: None,
            parent_id: None,
            owner_peer: Some("claude"),
            created_by: "agy",
            branch: Some("work/claude/k2"),
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    pm::add_dep(&conn, blocker_item.id, main_item.id).unwrap();

    let _ask = operator::create_ask(
        &ws,
        &conn,
        operator::CreateAskInput {
            from_peer: "claude",
            subject: "Approve K2 panel run?",
            body: "All tests pass; ready to spend 1h on kakapo.",
            recommendation: Some("Proceed"),
            options: vec!["Proceed".into(), "Hold".into()],
            item_id: Some(main_item.id),
            gh_issue_number: None,
            priority: "high",
            artifact_path: None,
            mirror_github: false,
            send_push: false,
        },
    )
    .unwrap();

    let job_log = ws.data_dir.join("failed-gate.log");
    std::fs::create_dir_all(&ws.data_dir).unwrap();
    std::fs::write(&job_log, "line1\nERROR: missing placement-inputs fixture\nexit 1\n").unwrap();
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command,
                           log_path, exit_file, status, exit_code, notify_master, started_at)
         VALUES ('k2-gate', 'peerswarm-demo-k2-gate.service', 'kakapo', 'claude', ?1, '.', '[]',
                 'cargo test --workspace', ?2, 'data/k2.exit', 'failed', 1, 0, '2026-11-29T10:00:00Z')",
        rusqlite::params![main_item.id, job_log.display().to_string()],
    )
    .unwrap();
    let failed_job_id = conn.last_insert_rowid();

    conn.execute(
        "INSERT INTO pane_snapshots (peer_id, ansi_content, plain_content, width, height, content_hash, updated_at)
         VALUES ('claude', 'Running cargo test', 'Running cargo test\nAnalyzing K2 failures', 120, 40, 'h1', ?1)",
        rusqlite::params![peerswarm::models::now_iso()],
    )
    .unwrap();

    let m = merge::enqueue_merge_with_review(
        &conn,
        Some(main_item.id),
        "work/claude/k2",
        "dev",
        Some("deadbeef"),
        "claude",
        "standard",
        Some("codex"),
        "K2 fix ready",
        None,
    )
    .unwrap();
    let report_path = ws.data_dir.join("rev-report.md");
    std::fs::write(&report_path, "# Review\n[IMPORTANT] Check overflow on high pids.").unwrap();
    let rev_res = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            merge_id: Some(m.id),
            item_id: Some(main_item.id),
            author_peer: "claude",
            reviewer_spec: "codex",
            requested_tier: "standard",
            branch: Some("work/claude/k2"),
            head_sha: Some("deadbeef"),
            artifact_path: Some("rev-report.md"),
            summary: "Audit K2 patch",
            engine: "auto",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    let rev = &rev_res.reviews[0];
    conn.execute(
        "UPDATE reviews SET report_path = ?1 WHERE id = ?2",
        rusqlite::params![report_path.display().to_string(), rev.id],
    )
    .unwrap();

    // Seed 9 operator<->claude messages so `chat` summary (>8 msgs) and `thread` (>=3 msgs) trigger
    for idx in 0..9 {
        let (from, to) = if idx % 2 == 0 {
            ("operator", "claude")
        } else {
            ("claude", "operator")
        };
        mail::send_mail(
            &ws,
            &conn,
            mail::SendMailInput {
                from_peer: from,
                to_target: to,
                kind: "chat",
                priority: "high",
                subject: "K2 chat",
                body: &format!("chat turn {idx}"),
                item_id: Some(main_item.id),
                tier_hint: None,
                thread_id: Some("op-claude"),
                artifact_path: None,
                allow_nudge: false,
            },
        )
        .unwrap();
    }

    // 1. Collect pending jobs and verify priority order (P0 asks/failed jobs -> P1 peers -> P2 rest)
    let existing = summarizer::load_summary_map(&conn).unwrap();
    let pending = summarizer::collect_all_pending_jobs(&ws, &conn, &existing, true).unwrap();
    assert!(!pending.is_empty());
    let first_p0 = pending.iter().position(|j| j.entity_type == "ask" || j.entity_type == "job").unwrap();
    let peer_pos = pending.iter().position(|j| j.entity_type == "peer" && j.entity_id == "claude").unwrap();
    let item_pos = pending.iter().position(|j| j.entity_type == "item" && j.entity_id == main_item.id.to_string()).unwrap();
    assert!(first_p0 < peer_pos, "asks & failed jobs must precede peers");
    assert!(peer_pos < item_pos, "peers must precede items/rest");
    assert!(pending.iter().any(|j| j.entity_type == "job" && j.entity_id == failed_job_id.to_string() && j.user_prompt.contains("missing placement-inputs")));
    assert!(pending.iter().any(|j| j.entity_type == "review" && j.entity_id == rev.id.to_string() && j.user_prompt.contains("Check overflow")));
    assert!(pending.iter().any(|j| j.entity_type == "merge" && j.entity_id == m.id.to_string()));
    assert!(pending.iter().any(|j| j.entity_type == "item" && j.entity_id == main_item.id.to_string() && j.user_prompt.contains("Publish placement inputs")));
    assert!(pending.iter().any(|j| j.entity_type == "chat" && j.entity_id == "claude"));
    assert!(pending.iter().any(|j| j.entity_type == "thread" && j.entity_id == "op-claude"));

    // 2. Verify summaries.v2 fields (`next`, `source`, `stale`), parser v2, and peer 120s interval + stale marking
    let parsed = summarizer::parse_llm_json_response_v2(
        r#"{"choices":[{"message":{"content":"{\"short_title\":\"Gate failed: 1 error\",\"summary\":\"Missing placement-inputs fixture on kakapo.\",\"next\":\"Re-run after agy publishes placement inputs.\"}"}}]}"#,
    )
    .unwrap();
    assert_eq!(parsed.next.as_deref(), Some("Re-run after agy publishes placement inputs."));

    summarizer::upsert_summary_v2(
        &conn,
        "peer",
        "claude",
        "oldhash",
        "Claude running K2",
        "Investigating failed gate on kakapo.",
        Some("Wait for placement inputs"),
        Some("pane tail, 60 lines + active work"),
        false,
        "deepseek-v4-flash",
    )
    .unwrap();
    // Re-collecting immediately after a fresh peer summary (<120s) with changed hash must mark it stale=true and skip enqueueing!
    let existing2 = summarizer::load_summary_map(&conn).unwrap();
    let pending2 = summarizer::collect_all_pending_jobs(&ws, &conn, &existing2, false).unwrap();
    assert!(
        !pending2.iter().any(|j| j.entity_type == "peer" && j.entity_id == "claude"),
        "peer summary updated <120s ago must be interval-gated"
    );
    let claude_sum = summarizer::get_summary(&conn, "peer", "claude").unwrap().unwrap();
    assert!(claude_sum.stale, "changed peer summary waiting on 120s interval must be marked stale=true");
    assert_eq!(claude_sum.next.as_deref(), Some("Wait for placement inputs"));
    assert_eq!(claude_sum.source.as_deref(), Some("pane tail, 60 lines + active work"));

    // 3. Verify summarizer health & capabilities on snapshot JSON
    summarizer::record_summarizer_call(&conn, "job", &failed_job_id.to_string(), true).unwrap();
    summarizer::record_summarizer_call(&conn, "ask", "1", false).unwrap();
    db::set_meta(&conn, "summarizer_backlog", "5").unwrap();

    let snap_str = server::build_snapshot_json(&ws).unwrap();
    let snap: serde_json::Value = serde_json::from_str(&snap_str).unwrap();
    let caps: Vec<&str> = snap["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    for expected in [
        "summaries.v2",
        "summaries.queue_idempotent",
        "digest",
        "read_marks",
        "chat",
        "push.deeplink",
        "session",
        "search",
        "stream.slim",
    ] {
        assert!(caps.contains(&expected), "missing capability {expected} in {caps:?}");
    }
    assert_eq!(snap["summarizer"]["model"], "deepseek-v4-flash");
    assert_eq!(snap["summarizer"]["calls_1h"], 2);
    assert_eq!(snap["summarizer"]["backlog"], 5);
    assert!(snap["summarizer"]["last_error_at"].is_string());
    assert_eq!(snap["summaries"]["peer"]["claude"]["stale"], true);
    assert_eq!(snap["summaries"]["peer"]["claude"]["next"], "Wait for placement inputs");
}

#[test]
fn test_dashboard_v2_digest_read_marks_chat_idempotency_wait_and_push_deeplinks() {
    use peerswarm::{db, merge, operator, pm, push, review, server, summarizer};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Seed events for digest counts & highlights
    let it = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "F1 KV foundation",
            body: "Core layout",
            kind: "feature",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("claude"),
            created_by: "agy",
            branch: Some("work/claude/f1"),
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    let m = merge::enqueue_merge_with_review(
        &conn,
        Some(it.id),
        "work/claude/f1",
        "dev",
        Some("20a3b9a"),
        "claude",
        "standard",
        Some("codex"),
        "F1 KV foundation",
        None,
    )
    .unwrap();
    let rv_res = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            merge_id: Some(m.id),
            item_id: Some(it.id),
            author_peer: "claude",
            reviewer_spec: "codex",
            requested_tier: "standard",
            branch: Some("work/claude/f1"),
            head_sha: Some("20a3b9a"),
            artifact_path: None,
            summary: "Review F1",
            engine: "auto",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    let rv = &rv_res.reviews[0];
    review::submit_review(
        &ws,
        &conn,
        review::SubmitReviewInput {
            id: rv.id,
            actor: "codex",
            verdict: "approved",
            actual_tier: Some("standard"),
            blockers_count: 0,
            important_count: 0,
            nits_count: 1,
            summary: "Looks clean",
            report_path: None,
            send_mail: false,
        },
    )
    .unwrap();
    merge::set_merge_status(&conn, m.id, "merged", "agy", Some("Landed"), Some("20a3b9a"), None).unwrap();
    pm::update_item(
        &conn,
        it.id,
        pm::UpdateItemInput {
            status: Some("done"),
            actor: "agy",
            ..Default::default()
        },
    )
    .unwrap();
    let ask = operator::create_ask(
        &ws,
        &conn,
        operator::CreateAskInput {
            from_peer: "claude",
            subject: "Cut v8.1 release?",
            body: "All gates green.",
            recommendation: Some("Cut v8.1"),
            options: vec!["Cut".into(), "Wait".into()],
            item_id: Some(it.id),
            gh_issue_number: None,
            priority: "high",
            artifact_path: None,
            mirror_github: false,
            send_push: false,
        },
    )
    .unwrap();
    db::log_event(
        &conn,
        "job.failed",
        "claude",
        "Job #99 'duel-k2' failed (exit=1)",
        Some(&serde_json::json!({"job_id": 99, "exit_code": 1})),
    )
    .unwrap();
    summarizer::upsert_summary_v2(
        &conn,
        "digest",
        "current",
        "dhash",
        "F1 landed; 1 ask waiting",
        "F1 merged cleanly; cut v8.1 ask awaits operator.",
        None,
        Some("events since last read"),
        false,
        "deepseek-v4-flash",
    )
    .unwrap();

    // Verify push.deeplink payloads (§4)
    let ask_push = push::build_ask_push_payload("claude", "Cut v8.1 release?", Some("Cut v8.1"), ask.id);
    assert_eq!(ask_push["title"], "claude needs a decision");
    assert_eq!(ask_push["url"], format!("/#ask/{}", ask.id));
    assert_eq!(ask_push["tag"], format!("peerswarm-ask-{}", ask.id));
    assert_eq!(ask_push["ask_id"], ask.id);

    let chat_push = push::build_chat_push_payload("claude", "Yes. maxq has windows a00-a20.");
    assert_eq!(chat_push["title"], "claude replied");
    assert_eq!(chat_push["url"], "/#chat/claude");
    assert_eq!(chat_push["tag"], "peerswarm-chat-claude");
    assert!(chat_push.get("ask_id").is_none());

    // Start test HTTP server
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_req = |raw: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        let (h, b) = buf.split_once("\r\n\r\n").unwrap_or((&buf, ""));
        (h.to_string(), b.to_string())
    };
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // 1. Check initial digest (6h default window)
    let (hdr, body) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(hdr.starts_with("HTTP/1.1 200 OK"));
    let snap: serde_json::Value = serde_json::from_str(&body).unwrap();
    let last_ev = snap["last_event_id"].as_i64().unwrap();
    assert!(last_ev > 0);
    assert_eq!(snap["digest"]["counts"]["asks_opened"], 1);
    assert_eq!(snap["digest"]["counts"]["merges_landed"], 1);
    assert_eq!(snap["digest"]["counts"]["reviews_approved"], 1);
    assert_eq!(snap["digest"]["counts"]["jobs_failed"], 1);
    assert_eq!(snap["digest"]["counts"]["items_done"], 1);
    assert_eq!(snap["digest"]["summary"]["short_title"], "F1 landed; 1 ask waiting");
    let highlights = snap["digest"]["highlights"].as_array().unwrap();
    assert!(!highlights.is_empty() && highlights.len() <= 6);
    assert_eq!(highlights[0]["kind"], "ask", "asks must rank highest in digest highlights");

    // 2. Unauthenticated POST /api/operator/read must fail with 401
    let read_body = format!(r#"{{"scope":"digest","up_to_event_id":{last_ev}}}"#);
    let (unauth_h, _) = http_req(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
        read_body.len(),
        read_body
    ));
    assert!(unauth_h.starts_with("HTTP/1.1 401 Unauthorized"));

    // 3. Authenticated POST /api/operator/read advances watermark & bumps version
    let ver_before = ver.load(Ordering::Relaxed);
    let (ok_h, ok_b) = http_req(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        read_body.len(),
        read_body
    ));
    assert!(ok_h.starts_with("HTTP/1.1 200 OK"));
    let read_v: serde_json::Value = serde_json::from_str(&ok_b).unwrap();
    assert_eq!(read_v["ok"], true);
    assert_eq!(read_v["watermark"], last_ev);
    assert!(ver.load(Ordering::Relaxed) > ver_before);

    // Lower value must be ignored monotonically (ok: true, returns higher watermark)
    let lower_body = r#"{"scope":"digest","up_to_event_id":1}"#;
    let (low_h, low_b) = http_req(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        lower_body.len(),
        lower_body
    ));
    assert!(low_h.starts_with("HTTP/1.1 200 OK"));
    let low_v: serde_json::Value = serde_json::from_str(&low_b).unwrap();
    assert_eq!(low_v["watermark"], last_ev);

    // Digest after reading up to last_ev has zero counts
    let (_, snap_after_read) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let snap2: serde_json::Value = serde_json::from_str(&snap_after_read).unwrap();
    assert_eq!(snap2["operator_read"]["digest"]["event_id"], last_ev);
    assert_eq!(snap2["digest"]["counts"]["asks_opened"], 0);
    assert_eq!(snap2["digest"]["counts"]["jobs_failed"], 0);

    // 4. Operator Chat send + client_id idempotency + default thread `op-claude` + reply_to
    let chat_send_body = r#"{"to":"claude","kind":"chat","priority":"high","subject":"","body":"Is the full panel split across maxq and kakapo?","client_id":"c-idemp-1"}"#;
    let (s1_h, s1_b) = http_req(&format!(
        "POST /api/operator/send HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        chat_send_body.len(),
        chat_send_body
    ));
    assert!(s1_h.starts_with("HTTP/1.1 200 OK"), "send1: {s1_h} {s1_b}");
    let s1_v: serde_json::Value = serde_json::from_str(&s1_b).unwrap();
    let msg1_id = s1_v["messages"][0]["id"].as_i64().unwrap();
    assert_eq!(s1_v["messages"][0]["thread_id"], "op-claude");

    // Retrying with the exact same client_id MUST return the exact same message id without duplicating!
    let (s2_h, s2_b) = http_req(&format!(
        "POST /api/operator/send HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        chat_send_body.len(),
        chat_send_body
    ));
    assert!(s2_h.starts_with("HTTP/1.1 200 OK"));
    let s2_v: serde_json::Value = serde_json::from_str(&s2_b).unwrap();
    assert_eq!(s2_v["messages"][0]["id"].as_i64().unwrap(), msg1_id);
    let chat_cnt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE client_id = 'c-idemp-1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(chat_cnt, 1, "idempotent client_id must not insert duplicate rows");

    // 5. `peerswarm wait` wakes immediately on unread operator chat mail and puts it first!
    let wake = mail::wait_for_events(&ws, &conn, "claude", 2, 50, false).unwrap();
    assert!(wake.woken);
    assert_eq!(wake.unread_messages[0].id, msg1_id);
    assert_eq!(wake.unread_messages[0].kind, "chat");

    // Snapshot shows awaiting_reply = true before peer answers
    let (_, snap3_b) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let snap3: serde_json::Value = serde_json::from_str(&snap3_b).unwrap();
    assert_eq!(snap3["operator_chat"]["threads"]["claude"]["awaiting_reply"], true);
    assert_eq!(snap3["operator_chat"]["threads"]["claude"]["unread"], 0);

    // 6. Peer replies via `mail::send_mail` (`--to operator --kind chat` without `--thread`):
    //    defaults to `op-claude`, does NOT create a duplicate OperatorAsk, increments unread!
    let asks_before = operator::list_asks(&conn, None, 40).unwrap().len();
    let reply_res = mail::send_mail_ext(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "claude",
            to_target: "operator",
            kind: "chat",
            priority: "normal",
            subject: "Re: panel",
            body: "Yes. maxq has windows a00-a20, kakapo has the rest.",
            item_id: Some(it.id),
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
        Some(msg1_id),
        None,
    )
    .unwrap();
    let msg2_id = reply_res.messages[0].id;
    assert_eq!(reply_res.messages[0].thread_id, "op-claude");
    assert_eq!(reply_res.messages[0].reply_to, Some(msg1_id));
    assert_eq!(
        operator::list_asks(&conn, None, 40).unwrap().len(),
        asks_before,
        "kind=chat reply to operator must not create a duplicate OperatorAsk"
    );

    // GET /api/operator/chat?peer=claude requires operator auth, returns oldest-first messages + asks + unread=1
    let (ch_unauth_h, _) = http_req("GET /api/operator/chat?peer=claude&limit=50 HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(ch_unauth_h.starts_with("HTTP/1.1 401 Unauthorized"));
    let (ch_h, ch_b) = http_req(&format!(
        "GET /api/operator/chat?peer=claude&limit=50 HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(ch_h.starts_with("HTTP/1.1 200 OK"));
    let ch_v: serde_json::Value = serde_json::from_str(&ch_b).unwrap();
    assert_eq!(ch_v["peer"], "claude");
    assert_eq!(ch_v["thread_id"], "op-claude");
    assert_eq!(ch_v["unread"], 1);
    assert_eq!(ch_v["messages"].as_array().unwrap().len(), 2);
    assert_eq!(ch_v["messages"][0]["id"], msg1_id);
    assert_eq!(ch_v["messages"][0]["from"], "operator");
    assert_eq!(ch_v["messages"][1]["id"], msg2_id);
    assert_eq!(ch_v["messages"][1]["from"], "claude");
    assert_eq!(ch_v["messages"][1]["reply_to"], msg1_id);
    assert!(ch_v["messages"][1]["read_at"].is_null());
    assert!(!ch_v["asks"].as_array().unwrap().is_empty());

    // Mark chat read via POST /api/operator/read -> unread drops to 0 and read_at is set
    let mark_chat_body = format!(r#"{{"scope":"chat","peer":"claude","up_to_message_id":{msg2_id}}}"#);
    let (mc_h, _) = http_req(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        mark_chat_body.len(),
        mark_chat_body
    ));
    assert!(mc_h.starts_with("HTTP/1.1 200 OK"));
    let (_, ch2_b) = http_req(&format!(
        "GET /api/operator/chat?peer=claude HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let ch2_v: serde_json::Value = serde_json::from_str(&ch2_b).unwrap();
    assert_eq!(ch2_v["unread"], 0);
    assert_eq!(ch2_v["read_up_to"], msg2_id);
    assert!(ch2_v["messages"][1]["read_at"].is_string());

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_dashboard_v2_peer_detail_resource_owners_slim_getters_and_gzip() {
    use flate2::read::GzDecoder;
    use peerswarm::{pm, server};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Seed long fields (>300 chars) across item, mail, subagent, and job
    let long_body = "X".repeat(600);
    let it = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Long body item",
            body: &long_body,
            kind: "task",
            priority: "p2",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("claude"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    let sent = mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "agy",
            to_target: "claude",
            kind: "assign",
            priority: "normal",
            subject: "Long mail",
            body: &long_body,
            item_id: Some(it.id),
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();
    let mail_id = sent.messages[0].id;
    let now = peerswarm::models::now_iso();
    conn.execute(
        "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at, total_tokens)
         VALUES ('claude:sub-long', 'claude', 'sess1', 'auditor', 'research', 'claude-opus-5-5', ?1, 'running', ?2, ?2, 1234)",
        rusqlite::params![long_body, now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at)
         VALUES ('long-job', 'peerswarm-demo-long-job.service', 'local', 'claude', '.', '[\"gpu0\"]', ?1, 'data/l.log', 'data/l.exit', 'running', 0, ?2)",
        rusqlite::params![long_body, now],
    )
    .unwrap();
    let job_id = conn.last_insert_rowid();

    // Seed a live resource ticket owned by our current PID linked to that job & peer
    let (my_pid, my_ticks) = peerswarm::proc_util::current_pid_and_ticks();
    conn.execute(
        "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, fenced_job_id, created_at, granted_at)
         VALUES ('[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'claude-job', 'run', ?3, ?4, ?4)",
        rusqlite::params![my_pid, my_ticks, job_id, now],
    )
    .unwrap();
    let ticket_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu0', 0)",
        rusqlite::params![ticket_seq],
    )
    .unwrap();
    conn.execute(
        "UPDATE jobs SET ticket_seq = ?1 WHERE id = ?2",
        rusqlite::params![ticket_seq, job_id],
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        s.read_to_end(&mut buf).unwrap();
        let sep = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let hdr = String::from_utf8_lossy(&buf[..sep]).to_string();
        (hdr, buf[sep + 4..].to_vec())
    };

    let keys = peerswarm::push::ensure_operator_keys(&ws).unwrap();

    // 1. GET /api/peer?id=claude (requires operator auth)
    let (p_h, p_b) = http_raw(&format!(
        "GET /api/peer?id=claude HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(p_h.starts_with("HTTP/1.1 200 OK"));
    let p_v: serde_json::Value = serde_json::from_slice(&p_b).unwrap();
    assert_eq!(p_v["peer"], "claude");
    assert_eq!(p_v["mail"][0]["id"], mail_id);
    assert_eq!(p_v["subagents"][0]["id"], "claude:sub-long");
    assert_eq!(p_v["jobs"][0]["id"], job_id);

    // 2. Resource holders[] carries owner_peer & job_id
    let (_, full_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let full_v: serde_json::Value = serde_json::from_slice(&full_b).unwrap();
    assert!(full_v.get("gpu_series").is_some());
    assert!(full_v.get("gpu_history_series").is_some());
    assert!(full_v["capabilities"].as_array().unwrap().iter().any(|v| v == "budget.execution_bias"));
    assert!(full_v["budget"]["peers"].as_array().unwrap().iter().all(|p| p["execution_bias"]["total_score"].is_number()));
    let gpu0 = full_v["resources"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "gpu0")
        .unwrap();
    assert_eq!(gpu0["holders"][0]["owner_peer"], "claude");
    assert_eq!(gpu0["holders"][0]["job_id"], job_id);

    // 3. GET /api/snapshot?slim=1 truncates long fields & omits gpu_series/token_series
    let (_, slim_b) = http_raw(&format!(
        "GET /api/snapshot?slim=1 HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let slim_v: serde_json::Value = serde_json::from_slice(&slim_b).unwrap();
    assert!(slim_v["capabilities"].as_array().unwrap().iter().any(|v| v == "budget.execution_bias"));
    assert!(slim_v["budget"]["peers"].as_array().unwrap().iter().all(|p| p["execution_bias"]["total_score"].is_number()));
    assert!(slim_v.get("gpu_series").is_none());
    assert!(slim_v.get("gpu_history_series").is_none());
    assert!(slim_v.get("token_series").is_none());
    assert_eq!(slim_v["items"][0]["body"].as_str().unwrap().len(), 300);
    assert_eq!(slim_v["items"][0]["body_truncated"], true);
    assert_eq!(slim_v["mail"][0]["body"].as_str().unwrap().len(), 300);
    assert_eq!(slim_v["mail"][0]["body_truncated"], true);
    assert_eq!(slim_v["subagents"][0]["brief"].as_str().unwrap().len(), 300);
    assert_eq!(slim_v["subagents"][0]["brief_truncated"], true);
    assert_eq!(slim_v["jobs"][0]["command"].as_str().unwrap().len(), 300);
    assert_eq!(slim_v["jobs"][0]["command_truncated"], true);

    // ?slim=1&series=1 retains gpu_series & token_series
    let (_, slim_ser_b) = http_raw(&format!(
        "GET /api/snapshot?slim=1&series=1 HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let slim_ser_v: serde_json::Value = serde_json::from_slice(&slim_ser_b).unwrap();
    assert!(slim_ser_v.get("gpu_series").is_some());
    assert!(slim_ser_v.get("gpu_history_series").is_some());
    assert!(slim_ser_v.get("token_series").is_some());

    // 4. On-demand full-row getters: /api/mail, /api/subagent, /api/item, /api/job
    let (_, m_b) = http_raw(&format!(
        "GET /api/mail?id={mail_id} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let m_v: serde_json::Value = serde_json::from_slice(&m_b).unwrap();
    assert_eq!(m_v["body"].as_str().unwrap().len(), 600);

    let (_, sub_b) = http_raw(&format!(
        "GET /api/subagent?id=claude:sub-long HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let sub_v: serde_json::Value = serde_json::from_slice(&sub_b).unwrap();
    assert_eq!(sub_v["brief"].as_str().unwrap().len(), 600);

    let (_, it_b) = http_raw(&format!(
        "GET /api/item?id={} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        it.id, keys.operator_token
    ));
    let it_v: serde_json::Value = serde_json::from_slice(&it_b).unwrap();
    assert_eq!(it_v["body"].as_str().unwrap().len(), 600);

    let (_, job_b) = http_raw(&format!(
        "GET /api/job?id={job_id} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    let job_v: serde_json::Value = serde_json::from_slice(&job_b).unwrap();
    assert_eq!(job_v["command"].as_str().unwrap().len(), 600);

    // 5. Accept-Encoding: gzip compresses /api/snapshot cleanly
    let (gz_h, gz_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nAccept-Encoding: gzip, deflate\r\n\r\n",
        keys.operator_token
    ));
    assert!(gz_h.starts_with("HTTP/1.1 200 OK"));
    assert!(gz_h.to_ascii_lowercase().contains("content-encoding: gzip"), "headers:\n{gz_h}");
    let mut dec = GzDecoder::new(&gz_b[..]);
    let mut gunzipped = String::new();
    dec.read_to_string(&mut gunzipped).unwrap();
    let gz_v: serde_json::Value = serde_json::from_str(&gunzipped).unwrap();
    assert_eq!(gz_v["project"], "demo");
    assert!(gz_b.len() < gunzipped.len(), "gzip payload should be smaller than uncompressed JSON");

    // 6. All stream modes preserve the same raw/history chart contract.
    for (path, has_series, slim) in [("/api/stream?slim=1", false, true),
        ("/api/stream?slim=1&series=1", true, true), ("/api/stream", true, false)] {
        use std::io::{BufRead, BufReader};
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        s.write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
        let mut rdr = BufReader::new(s);
        let mut snap_data = String::new();
        let mut l = String::new();
        for _ in 0..15 {
            l.clear();
            if rdr.read_line(&mut l).unwrap_or(0) == 0 {
                break;
            }
            if let Some(d) = l.strip_prefix("data: ") {
                snap_data = d.trim().to_string();
                break;
            }
        }
        let sse_snap: serde_json::Value = serde_json::from_str(&snap_data).unwrap();
        assert_eq!(sse_snap.get("gpu_series").is_some(), has_series);
        assert_eq!(sse_snap.get("gpu_history_series").is_some(), has_series);
        assert_eq!(sse_snap.get("token_series").is_some(), has_series);
        if slim { assert_eq!(sse_snap["items"][0]["body_truncated"], true); }
    }

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_dashboard_v2_session_reader_cross_session_sse_fts5_search_and_redaction() {
    use peerswarm::{push, server, sessions};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let _state_conn = open_workspace_db(&ws).unwrap();
    let mut conn = sessions::open_sessions_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // Build two Claude sessions (older + newer) to exercise cross-session boundary notices,
    // secret redaction, truncation, image->notice conversion, tool_call/tool_result pairing, and search!
    let long_assistant_text = format!(
        "Start of long analysis on placement-inputs. {} End of analysis.",
        "detail ".repeat(700)
    );
    assert!(long_assistant_text.len() > 4500);

    let fake_sk = ["sk-", "proj-AbCdEf1234567890XYZ987654"].concat();
    let fake_ghp = ["gh", "p_0123456789abcdefghijKLMNOPQRST"].concat();
    let sess1_path = ws.work_dir.join("claude-sess-old.jsonl");
    let sess1_lines = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({
            "type": "user",
            "timestamp": "2026-11-29T10:00:00Z",
            "message": {"role": "user", "content": format!(
                "Check env DEEPSEEK_API_KEY=ds_super_secret_123456 and {} and {} and token {}",
                fake_sk, fake_ghp, keys.operator_token
            )}
        }),
        serde_json::json!({
            "type": "assistant",
            "timestamp": "2026-11-29T10:00:05Z",
            "message": {
                "model": "claude-opus-5-5",
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "Secret reasoning about placement-inputs hidden in thinking"},
                    {"type": "text", "text": long_assistant_text}
                ]
            }
        }),
        serde_json::json!({
            "type": "user",
            "timestamp": "2026-11-29T10:00:08Z",
            "message": {
                "role": "user",
                "content": [
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgoAAAANSUhEUg=="}}
                ]
            }
        }),
    );
    std::fs::write(&sess1_path, sess1_lines).unwrap();

    let sess2_path = ws.work_dir.join("claude-sess-new.jsonl");
    let sess2_lines = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({
            "type": "assistant",
            "timestamp": "2026-11-29T11:00:00Z",
            "message": {
                "model": "claude-opus-5-5",
                "role": "assistant",
                "content": [
                    {"type": "tool_use", "id": "toolu_01", "name": "Bash", "input": {"command": "cargo test --workspace placement-inputs"}}
                ]
            }
        }),
        serde_json::json!({
            "type": "user",
            "timestamp": "2026-11-29T11:00:03Z",
            "message": {
                "role": "user",
                "content": [
                    {"type": "tool_result", "tool_use_id": "toolu_01", "content": format!("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abcdef1234567890\n{}Exit code: 0", "ok ".repeat(200))}
                ]
            }
        }),
        serde_json::json!({
            "type": "assistant",
            "timestamp": "2026-11-29T11:00:10Z",
            "message": {
                "model": "claude-opus-5-5",
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "Published placement-inputs to kakapo and verified placement-inputs hash."}
                ]
            }
        }),
    );
    std::fs::write(&sess2_path, sess2_lines).unwrap();

    // Also index one Codex rollout and one Antigravity transcript to prove all 3 CLIs normalize cleanly
    let codex_path = ws.work_dir.join("rollout-2026-11-29-codex1.jsonl");
    let codex_lines = format!(
        "{}\n{}\n",
        serde_json::json!({"timestamp":"2026-11-29T11:05:00Z","type":"turn_context","payload":{"model":"gpt-6.2-sol"}}),
        serde_json::json!({"timestamp":"2026-11-29T11:05:05Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Codex checked placement-inputs symlink on maxq."}]}}),
    );
    std::fs::write(&codex_path, codex_lines).unwrap();

    let agy_path = ws.work_dir.join("agy-transcript.jsonl");
    let agy_lines = format!(
        "{}\n{}\n",
        serde_json::json!({"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-11-29T11:06:00Z","content":"Run placement-inputs publish"}),
        serde_json::json!({"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-11-29T11:06:05Z","model":"gemini-4-neon-high","content":"Publishing placement-inputs now.","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"./scripts/publish.sh\""}}]}),
    );
    std::fs::write(&agy_path, agy_lines).unwrap();

    let n1 = sessions::index_session_file(&mut conn, "claude", "claude", "sess-old", "main", &sess1_path, Some(&keys.operator_token)).unwrap();
    let n2 = sessions::index_session_file(&mut conn, "claude", "claude", "sess-new", "main", &sess2_path, Some(&keys.operator_token)).unwrap();
    let n3 = sessions::index_session_file(&mut conn, "codex", "codex", "codex-1", "main", &codex_path, Some(&keys.operator_token)).unwrap();
    let n4 = sessions::index_session_file(&mut conn, "agy", "agy", "agy-1", "main", &agy_path, Some(&keys.operator_token)).unwrap();
    assert_eq!(n1, 4);
    assert_eq!(n2, 3);
    assert_eq!(n3, 1);
    assert_eq!(n4, 3);
    // Incremental re-index with no new bytes must insert 0
    assert_eq!(
        sessions::index_session_file(&mut conn, "claude", "claude", "sess-new", "main", &sess2_path, Some(&keys.operator_token)).unwrap(),
        0
    );

    // Verify ZERO secrets made it into SQLite session_events or session_events_fts!
    let leaked_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_events
             WHERE full_text LIKE '%ds_super_secret%'
                OR full_text LIKE ?2
                OR full_text LIKE ?3
                OR full_text LIKE '%eyJhbGci%'
                OR full_text LIKE ?1",
            rusqlite::params![
                format!("%{}%", keys.operator_token),
                format!("%{}%", &fake_sk[..14]),
                format!("%{}%", &fake_ghp[..10]),
            ],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(leaked_count, 0, "secrets MUST be redacted before storing/indexing in SQLite!");

    // Start HTTP server
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_get = |path: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        let (h, b) = buf.split_once("\r\n\r\n").unwrap_or((&buf, ""));
        (h.to_string(), b.to_string())
    };

    // 1. GET /api/session/claude returns newest-first events + cross-session boundary notice!
    let (h_all, b_all) = http_get("/api/session/claude?limit=20");
    assert!(h_all.starts_with("HTTP/1.1 200 OK"));
    let page_all: serde_json::Value = serde_json::from_str(&b_all).unwrap();
    assert_eq!(page_all["peer"], "claude");
    assert_eq!(page_all["sessions"].as_array().unwrap().len(), 2);
    let evs = page_all["events"].as_array().unwrap();
    // 7 real events + 1 cross-session boundary notice = 8
    assert_eq!(evs.len(), 8, "expected 7 events + 1 boundary notice, got {evs:?}");
    assert!(
        evs.iter().any(|e| e["kind"] == "notice" && e["text"].as_str().unwrap_or("").contains("Session boundary")),
        "expected cross-session boundary notice"
    );
    // Image block became notice event
    assert!(evs.iter().any(|e| e["kind"] == "notice" && e["text"].as_str().unwrap_or("").contains("image payload")));
    // Tool call key arg extracted & tool_result truncated at 400 chars with exit_code=0
    let tc = evs.iter().find(|e| e["kind"] == "tool_call").unwrap();
    assert_eq!(tc["tool"]["name"], "Bash");
    assert_eq!(tc["text"], "cargo test --workspace placement-inputs");
    let tr = evs.iter().find(|e| e["kind"] == "tool_result").unwrap();
    assert_eq!(tr["tool"]["call_id"], "toolu_01");
    assert_eq!(tr["tool"]["exit_code"], 0);
    assert_eq!(tr["truncated"], true);
    assert!(tr["text"].as_str().unwrap().chars().count() <= 400);

    // 2. Paging via ?before=<cursor> and ?around=<event_id>
    let (_, b_p1) = http_get("/api/session/claude?limit=3");
    let p1: serde_json::Value = serde_json::from_str(&b_p1).unwrap();
    assert_eq!(p1["has_more"], true);
    let cursor = p1["next_before"].as_str().unwrap();
    let (_, b_p2) = http_get(&format!("/api/session/claude?limit=3&before={cursor}"));
    let p2: serde_json::Value = serde_json::from_str(&b_p2).unwrap();
    assert!(!p2["events"].as_array().unwrap().is_empty());
    assert_ne!(p2["events"][0]["id"], p1["events"][0]["id"]);

    let long_ev = evs
        .iter()
        .find(|e| e["kind"] == "text" && e["truncated"] == true)
        .expect("long assistant text event");
    let long_ev_id = long_ev["id"].as_str().unwrap();
    let (_, b_around) = http_get(&format!("/api/session/claude?around={long_ev_id}&limit=5"));
    let around_v: serde_json::Value = serde_json::from_str(&b_around).unwrap();
    assert!(around_v["events"].as_array().unwrap().iter().any(|e| e["id"] == long_ev_id));
    assert!(around_v["next_after"].is_string());

    // 3. Single full event endpoint returns uncut redacted text (>4000 chars)
    let (ev_h, ev_b) = http_get(&format!("/api/session/claude/event?id={long_ev_id}"));
    assert!(ev_h.starts_with("HTTP/1.1 200 OK"));
    let ev_full: serde_json::Value = serde_json::from_str(&ev_b).unwrap();
    assert_eq!(ev_full["truncated"], false);
    assert!(ev_full["text"].as_str().unwrap().len() > 4500);
    assert!(ev_full["text"].as_str().unwrap().ends_with("End of analysis."));

    // 4. FTS5 search with <<>> snippets, thinking exclusion by default, kinds filter, & regex
    let (sr_h, sr_b) = http_get("/api/search?q=placement-inputs&peer=all&limit=10");
    assert!(sr_h.starts_with("HTTP/1.1 200 OK"));
    let sr_v: serde_json::Value = serde_json::from_str(&sr_b).unwrap();
    assert_eq!(sr_v["q"], "placement-inputs");
    let hits = sr_v["hits"].as_array().unwrap();
    assert!(hits.len() >= 4, "expected hits across claude/codex/agy, got {hits:?}");
    assert!(
        hits.iter().all(|h| h["event"]["kind"] != "thinking"),
        "default search must exclude thinking events"
    );
    assert!(hits[0]["snippet"].as_str().unwrap().contains("<<placement-inputs>>"));
    assert!(sr_v["indexed_through"].is_string());

    // Explicit kinds=thinking finds the thinking hit
    let (_, sr_th_b) = http_get("/api/search?q=placement-inputs&peer=claude&kinds=thinking");
    let sr_th: serde_json::Value = serde_json::from_str(&sr_th_b).unwrap();
    assert_eq!(sr_th["hits"].as_array().unwrap().len(), 1);
    assert_eq!(sr_th["hits"][0]["event"]["kind"], "thinking");

    // Regex search works
    let (_, sr_re_b) = http_get("/api/search?q=symlink%20on%20maxq&regex=1");
    let sr_re: serde_json::Value = serde_json::from_str(&sr_re_b).unwrap();
    assert_eq!(sr_re["hits"].as_array().unwrap().len(), 1);
    assert_eq!(sr_re["hits"][0]["event"]["peer"], "codex");

    // 5. SSE live tail: GET /api/session/claude/stream?after=<cursor> streams newer events oldest-first
    let after_id = tc["id"].as_str().unwrap();
    let mut sse_stream = TcpStream::connect(addr).unwrap();
    sse_stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sse_stream
        .write_all(
            format!(
                "GET /api/session/claude/stream?after={after_id} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
    let mut reader = BufReader::new(sse_stream);
    let mut sse_lines = Vec::new();
    let mut line = String::new();
    while sse_lines.len() < 20 {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                sse_lines.push(line.clone());
                if sse_lines.iter().filter(|l| l.starts_with("data: ")).count() >= 2 {
                    break;
                }
            }
        }
    }
    let joined_sse = sse_lines.join("");
    assert!(joined_sse.contains("Content-Type: text/event-stream"), "sse:\n{joined_sse}");
    assert!(joined_sse.contains("event: session"), "sse:\n{joined_sse}");
    assert!(joined_sse.contains("tool_result"), "first newer event should be tool_result (oldest-first), sse:\n{joined_sse}");
    assert!(joined_sse.contains("Published placement-inputs"), "second newer event should be final assistant text, sse:\n{joined_sse}");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_r2_security_cors_host_allowlist_origin_cookie_auth_and_logout() {
    use peerswarm::{artifact, push, server};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    let (art, _) = artifact::put_artifact(
        &ws,
        &conn,
        "sec-test.md",
        None,
        Some("secret report"),
        "note",
        None,
        Some("agy"),
        "test",
    )
    .unwrap();
    let sent = mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "agy",
            to_target: "claude",
            kind: "status",
            priority: "normal",
            subject: "auth check",
            body: "body",
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();
    let mail_id = sent.messages[0].id;

    // Pin a synthetic MagicDNS host via PEERSWARM_ALLOWED_HOSTS (never wildcard *.ts.net!)
    std::env::set_var("PEERSWARM_ALLOWED_HOSTS", "raptor.tailtest.ts.net");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_req = |raw: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        let (h, b) = buf.split_once("\r\n\r\n").unwrap_or((&buf, ""));
        (h.to_string(), b.to_string())
    };

    // 1. No Access-Control-Allow-Origin: * on any response (B1)
    let (snap_h, _) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"));
    assert!(
        !snap_h.to_ascii_lowercase().contains("access-control-allow-origin"),
        "wildcard ACAO must be removed! headers:\n{snap_h}"
    );

    // 2. Foreign Origin -> 403 Forbidden
    let (bad_origin_h, _) = http_req(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nOrigin: https://evil.example\r\n\r\n",
    );
    assert!(
        bad_origin_h.starts_with("HTTP/1.1 403 Forbidden"),
        "foreign Origin must be rejected: {bad_origin_h}"
    );

    // 3. Foreign *.ts.net Host (`evil.ts.net`) -> 403 Forbidden (exact allow-list, NOT wildcard *.ts.net!)
    let (evil_ts_h, _) = http_req(
        "GET /api/snapshot HTTP/1.1\r\nHost: evil.ts.net:7788\r\n\r\n",
    );
    assert!(
        evil_ts_h.starts_with("HTTP/1.1 403 Forbidden"),
        "foreign evil.ts.net Host must be rejected: {evil_ts_h}"
    );

    // 4. All sensitive GET endpoints reject unauthenticated requests with 401
    for sensitive in [
        "/api/session/claude".to_string(),
        "/api/search?q=test".to_string(),
        "/api/operator/chat?peer=claude".to_string(),
        format!("/api/mail?id={mail_id}"),
        "/api/subagent?id=missing".to_string(),
        "/api/peer?id=claude".to_string(),
        "/api/summary?kind=peer&id=claude".to_string(),
        format!("/api/artifact?path={}", art.rel_path),
    ] {
        let (h, _) = http_req(&format!("GET {sensitive} HTTP/1.1\r\nHost: localhost\r\n\r\n"));
        assert!(
            h.starts_with("HTTP/1.1 401 Unauthorized"),
            "endpoint {sensitive} must require auth, got: {h}"
        );
    }

    // 5. POST /api/operator/session with pinned MagicDNS Host sets Secure; HttpOnly; SameSite=Strict cookie
    let (sess_h, sess_b) = http_req(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: raptor.tailtest.ts.net:7788\r\nX-Operator-Token: {}\r\nContent-Length: 0\r\n\r\n",
        keys.operator_token
    ));
    assert!(sess_h.starts_with("HTTP/1.1 200 OK"), "session login failed: {sess_h} {sess_b}");
    let set_cookie_line = sess_h
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .expect("expected Set-Cookie header");
    assert!(
        set_cookie_line.contains("Secure; HttpOnly; SameSite=Strict"),
        "expected Secure; HttpOnly; SameSite=Strict on pinned .ts.net host, got: {set_cookie_line}"
    );
    let cookie_pair = set_cookie_line
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .split(';')
        .next()
        .unwrap()
        .trim()
        .to_string();
    assert!(
        cookie_pair.starts_with("__Host-peerswarm_session="),
        "expected __Host-peerswarm_session on pinned .ts.net host, got: {cookie_pair}"
    );

    // 6. Cookie grants access to sensitive GETs
    for sensitive in [
        "/api/session/claude".to_string(),
        "/api/search?q=test".to_string(),
        "/api/operator/chat?peer=claude".to_string(),
        format!("/api/mail?id={mail_id}"),
        "/api/peer?id=claude".to_string(),
        "/api/summary?kind=peer&id=claude".to_string(),
        format!("/api/artifact?path={}", art.rel_path),
    ] {
        let (h, _) = http_req(&format!(
            "GET {sensitive} HTTP/1.1\r\nHost: raptor.tailtest.ts.net:7788\r\nCookie: {cookie_pair}\r\n\r\n"
        ));
        assert!(
            h.starts_with("HTTP/1.1 200 OK") || h.starts_with("HTTP/1.1 202 Accepted"),
            "cookie auth failed for {sensitive}: {h}"
        );
    }

    // 7. DELETE /api/operator/session clears cookie
    let (del_h, _) = http_req(
        "DELETE /api/operator/session HTTP/1.1\r\nHost: raptor.tailtest.ts.net:7788\r\n\r\n",
    );
    assert!(del_h.starts_with("HTTP/1.1 200 OK"));
    assert!(del_h.contains("Max-Age=0"), "logout must expire cookie: {del_h}");

    std::env::remove_var("PEERSWARM_ALLOWED_HOSTS");
    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_r2_sessions_db_large_file_bounded_concurrent_writer_truncation_inode_cursor_and_rowid_sse() {
    use peerswarm::{db, push, server, sessions};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let _state_conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // 1. Verify separate `sessions.db` exists independently of `peerswarm.db` (`I2`)
    let mut sconn = sessions::open_sessions_db(&ws).unwrap();
    assert!(sessions::sessions_db_path(&ws).is_file());

    // 2. Large file (>18 MiB unseen -> tail-seek) + concurrent `peerswarm.db` writer proves ZERO lock contention (`B3`, `I2`)!
    let big_path = ws.work_dir.join("big-claude-session.jsonl");
    {
        let mut f = std::fs::File::create(&big_path).unwrap();
        let pad = "x".repeat(1600);
        for i in 0..11_500usize {
            writeln!(
                f,
                r#"{{"type":"assistant","timestamp":"2026-11-29T10:00:{:02}Z","message":{{"model":"claude-opus-5-5","role":"assistant","content":[{{"type":"text","text":"event-{i:06} {pad}"}}]}}}}"#,
                i % 60
            )
            .unwrap();
        }
        // Partial trailing line (no '\n') — must NOT be indexed!
        write!(
            f,
            r#"{{"type":"assistant","timestamp":"2026-11-29T11:59:59Z","message":{{"role":"assistant","content":[{{"type":"text","text":"partial-in-flight"#
        )
        .unwrap();
    }
    let big_len = std::fs::metadata(&big_path).unwrap().len();
    assert!(big_len > sessions::HUGE_FILE_TAIL_THRESHOLD);

    let writer_stop = Arc::new(AtomicBool::new(false));
    let writer_stop_bg = Arc::clone(&writer_stop);
    let ws_writer = ws.clone();
    let writer_handle = thread::spawn(move || -> (usize, Duration) {
        let conn = open_workspace_db(&ws_writer).unwrap();
        let mut writes = 0usize;
        let mut max_write_dur = Duration::ZERO;
        while !writer_stop_bg.load(Ordering::Relaxed) && writes < 50 {
            let t0 = Instant::now();
            db::log_event(&conn, "test.tick", "agy", &format!("tick {writes}"), None).unwrap();
            let d = t0.elapsed();
            if d > max_write_dur {
                max_write_dur = d;
            }
            writes += 1;
            thread::sleep(Duration::from_millis(2));
        }
        (writes, max_write_dur)
    });

    let t_idx = Instant::now();
    let indexed = sessions::index_session_file_bounded(
        &mut sconn,
        "claude",
        "claude",
        "big-sess",
        "main",
        &big_path,
        &[],
        sessions::DEFAULT_PASS_BYTE_CAP,
        false,
    )
    .unwrap();
    let idx_elapsed = t_idx.elapsed();
    writer_stop.store(true, Ordering::Relaxed);
    let (writes, max_write_dur) = writer_handle.join().unwrap();

    assert!(
        indexed > 100 && indexed < 4000,
        "tail-seek + 4 MiB cap should index only the tail window, got {indexed}"
    );
    assert!(writes >= 5, "concurrent peerswarm.db writer should keep writing smoothly");
    assert!(
        max_write_dur < Duration::from_secs(1),
        "peerswarm.db writes must never stall during sessions.db indexing (max={max_write_dur:?})"
    );
    assert!(
        idx_elapsed < Duration::from_secs(5),
        "bounded tail indexing should be fast, took {idx_elapsed:?}"
    );
    let partial_cnt: i64 = sconn
        .query_row(
            "SELECT COUNT(*) FROM session_events WHERE text LIKE '%partial-in-flight%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(partial_cnt, 0, "incomplete trailing line must not be indexed");

    // Tail-seeded >16 MiB file must advertise `older_history_truncated: true` on both
    // the page response AND the synthetic oldest notice event!
    let big_page = sessions::query_session_page(&sconn, "claude", None, None, 40, None).unwrap();
    assert!(
        big_page.older_history_truncated,
        "tail-seeded >16 MiB file should set older_history_truncated=true on SessionPageResponse"
    );
    let notice_cnt: i64 = sconn
        .query_row(
            "SELECT COUNT(*) FROM session_events WHERE peer_id = 'claude' AND kind = 'notice' AND text LIKE 'Older history not indexed%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(notice_cnt, 1, "exactly one older-history truncation notice should be inserted");
    let notice_ev = sessions::get_session_event_full(&sconn, "claude", "claude:big-sess:tail-truncated")
        .unwrap()
        .expect("tail-truncated notice event must exist");
    assert!(notice_ev.older_history_truncated);
    assert_eq!(notice_ev.kind, "notice");
    assert!(notice_ev.text.starts_with("Older history not indexed"));

    // 3. Truncated file & replaced (inode-changed) file detection (`I5`)
    let rot_path = ws.work_dir.join("rotate-session.jsonl");
    std::fs::write(
        &rot_path,
        concat!(
            r#"{"type":"user","timestamp":"2026-11-29T12:00:00Z","message":{"role":"user","content":"old-line-one"}}"#, "\n",
            r#"{"type":"user","timestamp":"2026-11-29T12:00:01Z","message":{"role":"user","content":"old-line-two"}}"#, "\n",
        ),
    )
    .unwrap();
    assert_eq!(
        sessions::index_session_file(&mut sconn, "codex", "claude", "rot", "main", &rot_path, None).unwrap(),
        2
    );
    std::fs::write(
        &rot_path,
        concat!(
            r#"{"type":"user","timestamp":"2026-11-29T12:05:00Z","message":{"role":"user","content":"trunc-fresh"}}"#, "\n",
        ),
    )
    .unwrap();
    assert_eq!(
        sessions::index_session_file(&mut sconn, "codex", "claude", "rot", "main", &rot_path, None).unwrap(),
        1
    );
    let old_gone: i64 = sconn
        .query_row(
            "SELECT COUNT(*) FROM session_events WHERE peer_id = 'codex' AND text LIKE '%old-line%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(old_gone, 0, "stale rows from truncated file must be removed");

    let rot_tmp = ws.work_dir.join("rotate-session.jsonl.new");
    std::fs::write(
        &rot_tmp,
        concat!(
            r#"{"type":"user","timestamp":"2026-11-29T12:10:00Z","message":{"role":"user","content":"replaced-inode-event-alpha-1234567890"}}"#, "\n",
            r#"{"type":"user","timestamp":"2026-11-29T12:10:01Z","message":{"role":"user","content":"replaced-inode-event-beta-1234567890"}}"#, "\n",
        ),
    )
    .unwrap();
    std::fs::rename(&rot_tmp, &rot_path).unwrap();
    assert_eq!(
        sessions::index_session_file(&mut sconn, "codex", "claude", "rot", "main", &rot_path, None).unwrap(),
        2
    );
    let trunc_gone: i64 = sconn
        .query_row(
            "SELECT COUNT(*) FROM session_events WHERE peer_id = 'codex' AND text = 'trunc-fresh'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(trunc_gone, 0, "stale rows from inode-replaced file must be removed");

    // 4. Unknown `before` cursor -> 400 (`I6`) & `rowid`-based SSE tail delivers late older-ts event (`I4`)!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_get = |path: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        let (h, b) = buf.split_once("\r\n\r\n").unwrap_or((&buf, ""));
        (h.to_string(), b.to_string())
    };

    let (bad_cur_h, _) = http_get("/api/session/codex?before=nonexistent-cursor");
    assert!(bad_cur_h.starts_with("HTTP/1.1 400 Bad Request"), "got: {bad_cur_h}");
    let (bad_srch_cur_h, _) = http_get("/api/search?q=replaced&before=nonexistent-cursor");
    assert!(bad_srch_cur_h.starts_with("HTTP/1.1 400 Bad Request"), "got: {bad_srch_cur_h}");

    let (_, head_body) = http_get("/api/session/codex?limit=5");
    let head_v: serde_json::Value = serde_json::from_str(&head_body).unwrap();
    let prev_head_id = head_v["head"].as_str().unwrap().to_string();

    let late_path = ws.work_dir.join("late-older-ts.jsonl");
    std::fs::write(
        &late_path,
        concat!(
            r#"{"type":"user","timestamp":"2026-11-29T12:00:00Z","message":{"role":"user","content":"late-indexed-older-timestamp-event"}}"#, "\n",
        ),
    )
    .unwrap();
    sessions::index_session_file(&mut sconn, "codex", "claude", "late-sess", "main", &late_path, None).unwrap();

    let mut sse_stream = TcpStream::connect(addr).unwrap();
    sse_stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sse_stream
        .write_all(
            format!(
                "GET /api/session/codex/stream?after={prev_head_id} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
    let mut reader = BufReader::new(sse_stream);
    let mut collected = String::new();
    let mut line = String::new();
    for _ in 0..10 {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        collected.push_str(&line);
        if collected.contains("late-indexed-older-timestamp-event") {
            break;
        }
    }
    assert!(
        collected.contains("late-indexed-older-timestamp-event"),
        "rowid-keyed SSE tail must deliver late-indexed events with older timestamps:\n{collected}"
    );

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_r2_concurrent_send_dedupe_conflict_and_watermark_bounds() {
    use peerswarm::{push, server};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Barrier};

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    // 1. 6 concurrent retries with identical client_id + body -> ONLY 1 message sent (`I7`)
    let barrier = Arc::new(Barrier::new(6));
    let mut threads = Vec::new();
    for _ in 0..6 {
        let bar = Arc::clone(&barrier);
        let tok = keys.operator_token.clone();
        threads.push(thread::spawn(move || -> (String, serde_json::Value) {
            let body = r#"{"to":"claude","kind":"chat","priority":"high","subject":"","body":"Concurrent dedupe test","client_id":"race-cid-1"}"#;
            bar.wait();
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            s.write_all(
                format!(
                    "POST /api/operator/send HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {tok}\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .unwrap();
            let mut buf = String::new();
            s.read_to_string(&mut buf).unwrap();
            let (h, b) = buf.split_once("\r\n\r\n").unwrap();
            (h.to_string(), serde_json::from_str(b).unwrap())
        }));
    }
    let mut ids = Vec::new();
    for th in threads {
        let (h, v) = th.join().unwrap();
        assert!(h.starts_with("HTTP/1.1 200 OK"), "concurrent send failed: {h} {v}");
        ids.push(v["messages"][0]["id"].as_i64().unwrap());
    }
    assert!(ids.iter().all(|&id| id == ids[0]), "all retries must get same msg id: {ids:?}");
    let row_cnt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE client_id = 'race-cid-1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(row_cnt, 1, "atomic insert-first dedupe must insert exactly 1 message");

    // 2. Reusing same client_id with a DIFFERENT body -> 409 Conflict (`I7`)
    let http_post = |path: &str, body: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(
            format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{body}",
                keys.operator_token,
                body.len()
            )
            .as_bytes(),
        )
        .unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        let (h, b) = buf.split_once("\r\n\r\n").unwrap_or((&buf, ""));
        (h.to_string(), b.to_string())
    };
    let (conf_h, _) = http_post(
        "/api/operator/send",
        r#"{"to":"claude","kind":"chat","priority":"high","subject":"","body":"DIFFERENT BODY!","client_id":"race-cid-1"}"#,
    );
    assert!(
        conf_h.starts_with("HTTP/1.1 409 Conflict"),
        "reused client_id with different body must return 409, got: {conf_h}"
    );

    // 3. Watermark bounds (`N1`)
    let max_ev_id: i64 = conn
        .query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))
        .unwrap();
    let (wm_h, wm_b) = http_post(
        "/api/operator/read",
        r#"{"scope":"digest","up_to_event_id":999999999}"#,
    );
    assert!(wm_h.starts_with("HTTP/1.1 200 OK"));
    let wm_v: serde_json::Value = serde_json::from_str(&wm_b).unwrap();
    assert_eq!(wm_v["watermark"].as_i64().unwrap(), max_ev_id);

    let (bad_peer_h, _) = http_post(
        "/api/operator/read",
        r#"{"scope":"chat","peer":"ghost-peer","up_to_message_id":10}"#,
    );
    assert!(bad_peer_h.starts_with("HTTP/1.1 400 Bad Request"));

    mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "claude",
            to_target: "operator",
            kind: "chat",
            priority: "normal",
            subject: "reply",
            body: "done",
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();
    let (all_h, _) = http_post(
        "/api/operator/read",
        r#"{"scope":"chat","peer":"all","up_to_message_id":999999}"#,
    );
    assert!(all_h.starts_with("HTTP/1.1 200 OK"));
    let ov = peerswarm::operator::load_operator_chat_overview(&ws, &conn).unwrap();
    assert_eq!(ov.unread_total, 0, "marking chat 'all' read must clear unread_total");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_r2_summarizer_redaction_lazy_artifact_review_bullets_and_tags() {
    use peerswarm::{artifact, push, review, server, summarizer};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let mut ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    let mock_ds_key = ["sk-", "mock-deepseek-secret-999999999999"].concat();
    let mock_hf_tok = ["h", "f_AbCdEfGhIjKlMnOpQrStUvWxYz"].concat();
    let key_file = ws.work_dir.join("mock_deepseek.key");
    std::fs::write(&key_file, format!("{mock_ds_key}\n")).unwrap();
    ws.config.summarizer.enabled = true;
    ws.config.summarizer.api_key_file = Some(key_file.display().to_string());

    let art_body = format!(
        "# KV Cache RFC\nDo not leak {mock_hf_tok} or postgres://db:pw123@host/db or {mock_ds_key}.\nUse FP8 scales on SM120."
    );
    let (art, _) = artifact::put_artifact(
        &ws,
        &conn,
        "kv-rfc.md",
        None,
        Some(&art_body),
        "brief",
        None,
        Some("claude"),
        "KV cache RFC",
    )
    .unwrap();
    let rev_res = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "design",
            merge_id: None,
            item_id: None,
            author_peer: "claude",
            reviewer_spec: "codex",
            requested_tier: "standard",
            branch: None,
            head_sha: None,
            artifact_path: Some(&art.rel_path),
            summary: "Audit KV RFC with GH_TOKEN=abc12",
            engine: "auto",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    let rev_id = rev_res.reviews[0].id;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_get = |path: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).unwrap();
        let (h, b) = buf.split_once("\r\n\r\n").unwrap_or((&buf, ""));
        (h.to_string(), b.to_string())
    };

    let (trav_h, _) = http_get("/api/summary?kind=artifact&id=../../etc/passwd");
    assert!(trav_h.starts_with("HTTP/1.1 404 Not Found"), "traversal must return 404: {trav_h}");
    let (miss_h, _) = http_get("/api/summary?kind=artifact&id=does-not-exist.md");
    assert!(miss_h.starts_with("HTTP/1.1 404 Not Found"));

    let (pend_h, pend_b) = http_get(&format!("/api/summary?kind=artifact&id={}", art.rel_path));
    assert!(pend_h.starts_with("HTTP/1.1 202 Accepted"), "expected 202: {pend_h} {pend_b}");
    let pend_v: serde_json::Value = serde_json::from_str(&pend_b).unwrap();
    assert_eq!(pend_v["pending"], true);
    assert_eq!(pend_v["kind"], "artifact");
    assert!(pend_v["last_failure_at"].is_null());
    // In-progress artifact attempt must not fake a failure, but an aged
    // unfinished reservation is reported as interrupted for this exact hash.
    conn.execute("INSERT INTO summarizer_calls(entity_type,entity_id,ok,created_at,finished_at,source_hash)
        SELECT entity_type,entity_id,0,strftime('%Y-%m-%dT%H:%M:%SZ','now'),NULL,source_hash
        FROM summary_requests WHERE entity_type='artifact' AND entity_id=?1", [&art.rel_path]).unwrap();
    let (_, running_body) = http_get(&format!("/api/summary?kind=artifact&id={}", art.rel_path));
    assert!(serde_json::from_str::<serde_json::Value>(&running_body).unwrap()["last_failure_at"].is_null());
    conn.execute("UPDATE summarizer_calls SET created_at=strftime('%Y-%m-%dT%H:%M:%SZ','now','-5 minutes') WHERE entity_id=?1", [&art.rel_path]).unwrap();
    let (_, interrupted_body) = http_get(&format!("/api/summary?kind=artifact&id={}", art.rel_path));
    assert!(serde_json::from_str::<serde_json::Value>(&interrupted_body).unwrap()["last_failure_at"].is_string());
    conn.execute("DELETE FROM summarizer_calls WHERE entity_id=?1 AND finished_at IS NULL", [&art.rel_path]).unwrap();
    conn.execute("UPDATE summary_requests SET requested_at='2000-01-01T00:00:00Z' WHERE entity_id=?1",
        [&art.rel_path]).unwrap();
    summarizer::record_summarizer_call(&conn, "artifact", &art.rel_path, false).unwrap();
    conn.execute(
        "INSERT INTO summarizer_retries(entity_type,entity_id,source_hash,failures,last_failure_at,retry_at)
         SELECT entity_type,entity_id,source_hash,1,'2026-11-30T00:00:00Z','2026-11-30T00:01:00Z'
         FROM summary_requests WHERE entity_type='artifact' AND entity_id=?1",
        [&art.rel_path],
    ).unwrap();
    let (retry_h, retry_b) = http_get(&format!("/api/summary?kind=artifact&id={}", art.rel_path));
    assert!(retry_h.starts_with("HTTP/1.1 202 Accepted"));
    let retry_v: serde_json::Value = serde_json::from_str(&retry_b).unwrap();
    assert!(retry_v["last_failure_at"].as_str().is_some());
    assert_eq!(conn.query_row("SELECT requested_at FROM summary_requests WHERE entity_id=?1",
        [&art.rel_path], |r| r.get::<_, String>(0)).unwrap(), "2000-01-01T00:00:00Z");

    let existing = summarizer::load_summary_map(&conn).unwrap();
    let jobs = summarizer::collect_all_pending_jobs(&ws, &conn, &existing, false).unwrap();
    let art_job = jobs
        .iter()
        .find(|j| j.entity_type == "artifact" && j.entity_id == art.rel_path)
        .expect("lazy artifact request must be queued in summarizer");
    assert_eq!(art_job.priority, 0);
    assert!(!art_job.user_prompt.contains(&mock_hf_tok[..12]), "artifact prompt must be redacted");
    assert!(!art_job.user_prompt.contains("pw123"), "artifact URL password must be redacted");
    assert!(!art_job.user_prompt.contains(&mock_ds_key[..16]), "API key literal must be redacted");

    let rev_job = jobs
        .iter()
        .find(|j| j.entity_type == "review" && j.entity_id == rev_id.to_string())
        .expect("review job queued");
    assert!(!rev_job.user_prompt.contains("abc12"), "review short secret must be redacted");

    let parsed = summarizer::parse_llm_json_response_v2(
        r#"{"choices":[{"message":{"content":"{\"short_title\":\"KV Cache FP8 RFC\",\"summary\":\"Proposes FP8 KV scales on SM120 with zero precision loss.\",\"bullets\":[\"Uses per-block FP8 scales\",\"Reduces KV footprint by 50%\",\"Keeps exact prefix-cache restores\"],\"tags\":[\"KV-Cache\",\"MLA\",\"SM120\"],\"next\":\"Approve RFC for implementation\"}"}}]}"#,
    )
    .unwrap();
    assert_eq!(parsed.bullets.len(), 3);
    assert_eq!(parsed.tags, vec!["kv-cache", "mla", "sm120"]);

    summarizer::upsert_summary_full(
        &conn,
        "artifact",
        &art.rel_path,
        &art_job.source_hash,
        &parsed.short_title,
        &parsed.summary,
        &parsed.bullets,
        &parsed.tags,
        parsed.next.as_deref(),
        Some("artifact document"),
        false,
        "deepseek-v4-flash",
    )
    .unwrap();

    let (ready_h, ready_b) = http_get(&format!("/api/summary?kind=artifact&id={}", art.rel_path));
    assert!(ready_h.starts_with("HTTP/1.1 200 OK"), "cached artifact summary: {ready_h} {ready_b}");
    let ready_v: serde_json::Value = serde_json::from_str(&ready_b).unwrap();
    assert_eq!(ready_v["kind"], "artifact");
    assert_eq!(ready_v["short_title"], "KV Cache FP8 RFC");
    assert_eq!(ready_v["bullets"].as_array().unwrap().len(), 3);
    assert_eq!(ready_v["tags"], serde_json::json!(["kv-cache", "mla", "sm120"]));
    assert!(ready_v["generated_at"].is_string());

    let (rp_h, _) = http_get(&format!("/api/summary?kind=review&id={rev_id}"));
    assert!(rp_h.starts_with("HTTP/1.1 202 Accepted"));
    conn.execute("INSERT INTO summarizer_calls(entity_type,entity_id,ok,created_at,finished_at)
        VALUES('review',?1,0,strftime('%Y-%m-%dT%H:%M:%SZ','now'),NULL)", [rev_id.to_string()]).unwrap();
    let (_, running_review) = http_get(&format!("/api/summary?kind=review&id={rev_id}"));
    assert!(serde_json::from_str::<serde_json::Value>(&running_review).unwrap()["last_failure_at"].is_null());
    conn.execute("UPDATE summarizer_calls SET finished_at=created_at WHERE entity_type='review' AND entity_id=?1", [rev_id.to_string()]).unwrap();
    let (_, failed_review) = http_get(&format!("/api/summary?kind=review&id={rev_id}"));
    assert!(serde_json::from_str::<serde_json::Value>(&failed_review).unwrap()["last_failure_at"].is_string());
    summarizer::upsert_summary_full(
        &conn,
        "review",
        &rev_id.to_string(),
        &rev_job.source_hash,
        "Review #1: 0 blockers",
        "Design RFC looks solid.",
        &["Verified FP8 scale invariants".into(), "No lock contention".into(), "Ready to merge".into()],
        &["review".into(), "kv-cache".into()],
        Some("Land on dev"),
        Some("review verdict + report"),
        false,
        "deepseek-v4-flash",
    )
    .unwrap();
    let (rr_h, rr_b) = http_get(&format!("/api/summary?kind=review&id={rev_id}"));
    assert!(rr_h.starts_with("HTTP/1.1 200 OK"));
    let rr_v: serde_json::Value = serde_json::from_str(&rr_b).unwrap();
    assert_eq!(rr_v["bullets"].as_array().unwrap().len(), 3);
    assert_eq!(rr_v["tags"], serde_json::json!(["review", "kv-cache"]));

    let parsed_no_tags = summarizer::parse_llm_json_response_v2(
        r#"{"choices":[{"message":{"content":"{\"short_title\":\"No tags\",\"summary\":\"Plain summary.\"}"}}]}"#,
    )
    .unwrap();
    assert!(parsed_no_tags.tags.is_empty());

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}


#[test]
fn test_r2_followups_missing_host_400_and_redacted_job_log_panes_snapshot() {
    use peerswarm::{push, server};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // Build synthetic fixtures via runtime concatenation so static secret scanners never false-positive
    let gl_log = ["glp", "at-AbCdEf1234567890_xyz"].concat();
    let sk_live = ["sk_", "live_51AbCdEfGhIjKlMnOpQrSt"].concat();
    let npm_cmd = ["np", "m_AbCdEfGhIjKlMnOpQrStUvWx"].concat();
    let gl_pane = ["glp", "at-PaneAnsiSecret12345"].concat();
    let npm_pane = ["np", "m_PanePlainSecret12345678"].concat();
    let rk_mail = ["rk_", "test_9876543210AbCdEf"].concat();
    let openssh_mail = ["b3BlbnNzaC1rZXkt", "djEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMw"].concat();

    // Seed a job with a secret in command & a log file containing multiple I1 secrets + a legitimate git SHA
    let log_path = ws.data_dir.join("test-job-redaction.log");
    std::fs::create_dir_all(&ws.data_dir).unwrap();
    std::fs::write(
        &log_path,
        format!(
            "running git show 663e23543ab92d6a3fc1a9856e2926f01092b203\n\
             {gl_log} {sk_live}\n\
             Cookie: peerswarm_session=leakedcookie12345; foo=bar\n\
             Ocp-Apim-Subscription-Key: 0123456789abcdef0123456789abcdef\n\
             op token leaked: {}\n",
            keys.operator_token
        ),
    )
    .unwrap();
    let job_cmd = format!(
        "curl -H \"X-Api-Key: fedcba9876543210fedcba9876543210\" --token {npm_cmd}"
    );
    conn.execute(
        "INSERT INTO jobs (name, peer_id, unit_name, host, workdir, command, log_path, exit_file, status, started_at, finished_at)
         VALUES ('red-job', 'claude', 'peerswarm-red-job.service', 'local', '/tmp',
                 ?1, ?2, '/tmp/red-job.exit', 'succeeded', '2026-11-29T12:00:00Z', '2026-11-29T12:00:01Z')",
        rusqlite::params![job_cmd, log_path.to_string_lossy().to_string()],
    )
    .unwrap();
    let job_id = conn.last_insert_rowid();

    // Seed a pane snapshot containing real ANSI escape codes + secrets in both ansi_content and plain_content
    let pane_ansi = format!("\x1b[32m{gl_pane}\x1b[0m sig=AbCdEf0123456789%2B%2F%3Dxyz");
    let pane_plain = format!("plain {npm_pane} commit 663e23543ab92d6a3fc1a9856e2926f01092b203");
    conn.execute(
        "INSERT INTO pane_snapshots (peer_id, ansi_content, plain_content, width, height, content_hash, updated_at)
         VALUES ('claude', ?1, ?2, 120, 40, 'h1', '2026-11-29T12:00:00Z')",
        rusqlite::params![pane_ansi, pane_plain],
    )
    .unwrap();

    // Seed mail body & subagent brief containing secrets + git SHA
    let mail_body = format!(
        "Saw stripe key {rk_mail} and bare {openssh_mail} on commit 663e23543ab92d6a3fc1a9856e2926f01092b203"
    );
    mail::send_mail(
        &ws,
        &conn,
        mail::SendMailInput {
            from_peer: "claude",
            to_target: "agy",
            kind: "status",
            priority: "normal",
            subject: "Status check",
            body: &mail_body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: false,
        },
    )
    .unwrap();
    conn.execute(
        "INSERT INTO subagents (id, peer_id, parent_session_id, name, role, model, brief, status, started_at, last_seen_at)
         VALUES ('claude:sub-sec', 'claude', 'sess-1', 'auditor', 'Auditor', 'opus',
                 'Audit with secret AbCdEfGh1234567890IjKlMnOpQrStUv on sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
                 'running', '2026-11-29T12:00:00Z', '2026-11-29T12:00:01Z')",
        [],
    )
    .unwrap();
    drop(conn);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_req = |raw: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let text = String::from_utf8_lossy(&buf).to_string();
        let (h, b) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        (h.to_string(), b.to_string())
    };

    // 1. Missing Host header on HTTP/1.1 -> 400 Bad Request
    let (no_host_h, _) = http_req("GET /api/snapshot HTTP/1.1\r\n\r\n");
    assert!(
        no_host_h.starts_with("HTTP/1.1 400 Bad Request"),
        "HTTP/1.1 without Host must return 400, got: {no_host_h}"
    );

    // 2. /api/job-log redacts secrets while keeping git commit SHA
    let (jl_h, jl_b) = http_req(&format!(
        "GET /api/job-log?id={job_id}&lines=50 HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(jl_h.starts_with("HTTP/1.1 200 OK"), "job-log failed: {jl_h}");
    for leaked in [
        gl_log.as_str(),
        sk_live.as_str(),
        "leakedcookie12345",
        "0123456789abcdef0123456789abcdef",
        keys.operator_token.as_str(),
    ] {
        assert!(!jl_b.contains(leaked), "/api/job-log leaked '{leaked}': {jl_b}");
    }
    assert!(jl_b.contains("663e23543ab92d6a3fc1a9856e2926f01092b203"));

    // 3. /api/panes redacts ansi_content and plain_content while keeping git commit SHA
    let (pn_h, pn_b) = http_req(&format!(
        "GET /api/panes HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(pn_h.starts_with("HTTP/1.1 200 OK"), "panes failed: {pn_h}");
    for leaked in [
        gl_pane.as_str(),
        "AbCdEf0123456789%2B%2F%3Dxyz",
        npm_pane.as_str(),
    ] {
        assert!(!pn_b.contains(leaked), "/api/panes leaked '{leaked}': {pn_b}");
    }
    assert!(pn_b.contains("663e23543ab92d6a3fc1a9856e2926f01092b203"));

    // 4. /api/snapshot redacts mail[].body, subagents[].brief, and jobs[].command
    let (sn_h, sn_b) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(sn_h.starts_with("HTTP/1.1 200 OK"), "snapshot failed: {sn_h}");
    for leaked in [
        rk_mail.as_str(),
        &openssh_mail[..19],
        "AbCdEfGh1234567890IjKlMnOpQrStUv",
        "fedcba9876543210fedcba9876543210",
        npm_cmd.as_str(),
    ] {
        assert!(!sn_b.contains(leaked), "/api/snapshot leaked '{leaked}': {sn_b}");
    }
    assert!(sn_b.contains("663e23543ab92d6a3fc1a9856e2926f01092b203"));
    assert!(sn_b.contains("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"));

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}


#[test]
fn test_passkey_webauthn_es256_register_login_counter_replay_and_revocation() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    use p256::ecdsa::signature::Signer;
    use p256::ecdsa::{Signature, SigningKey};
    use p256::pkcs8::EncodePublicKey;
    use peerswarm::{auth, push, server};
    use rand::rngs::OsRng;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let mut ws = Workspace::discover(Some(&root)).unwrap();
    // Configure public HTTPS origin per §8.2
    ws.config.dashboard.public_origin = Some("https://raptor.tailc49225.ts.net:7788".into());
    state::init_workspace(&ws, true).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    assert_eq!(keys.webauthn_user_handle.len(), 22, "16-byte base64url user handle");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_req = |raw: &str| -> (String, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let text = String::from_utf8_lossy(&buf).to_string();
        let (h, b) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        (h.to_string(), b.to_string())
    };
    let extract_cookie = |hdrs: &str| -> String {
        hdrs.lines()
            .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
            .expect("expected Set-Cookie header")
            .split_once(':')
            .unwrap()
            .1
            .trim()
            .split(';')
            .next()
            .unwrap()
            .trim()
            .to_string()
    };

    let pub_host = "raptor.tailc49225.ts.net:7788";
    let pub_origin = "https://raptor.tailc49225.ts.net:7788";
    let rp_id = "raptor.tailc49225.ts.net";
    let rp_hash = auth::sha256_bytes(rp_id.as_bytes());

    // 1. Unauthenticated /api/snapshot & /api/stream -> 401 auth_required; Sec-Fetch-Site: cross-site -> 403 foreign_origin
    let (u_snap_h, u_snap_b) = http_req(&format!("GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\n\r\n"));
    assert!(u_snap_h.starts_with("HTTP/1.1 401 Unauthorized"), "{u_snap_h}");
    let u_snap_v: serde_json::Value = serde_json::from_str(&u_snap_b).unwrap();
    assert_eq!(u_snap_v["code"], "auth_required");

    let (u_sse_h, _) = http_req(&format!("GET /api/stream?slim=1 HTTP/1.1\r\nHost: {pub_host}\r\n\r\n"));
    assert!(u_sse_h.starts_with("HTTP/1.1 401 Unauthorized"));

    let (sfs_h, sfs_b) = http_req(&format!(
        "GET /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nSec-Fetch-Site: cross-site\r\n\r\n"
    ));
    assert!(sfs_h.starts_with("HTTP/1.1 403 Forbidden"));
    assert_eq!(serde_json::from_str::<serde_json::Value>(&sfs_b).unwrap()["code"], "foreign_origin");

    // 2. Open GET /api/operator/session returns exact §8.7 status shape
    let (st_h, st_b) = http_req(&format!(
        "GET /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(st_h.starts_with("HTTP/1.1 200 OK"));
    let st_v: serde_json::Value = serde_json::from_str(&st_b).unwrap();
    assert_eq!(st_v["session"]["active"], false);
    assert_eq!(st_v["passkeys"]["enabled"], true);
    assert_eq!(st_v["passkeys"]["rp_id"], rp_id);
    assert_eq!(st_v["passkeys"]["origin"], pub_origin);
    assert_eq!(st_v["passkeys"]["any_registered"], false);
    assert_eq!(st_v["token_valid"], true);

    // 3. Capabilities include auth.session, auth.passkey, artifact.raw, summaries.bullets, summaries.artifact
    let (snap_h, snap_b) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"));
    let snap_v: serde_json::Value = serde_json::from_str(&snap_b).unwrap();
    let caps: Vec<&str> = snap_v["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    for want in [
        "summaries.v2",
        "summaries.bullets",
        "summaries.artifact",
        "summaries.queue_idempotent",
        "artifact.raw",
        "auth.session",
        "auth.passkey",
        "stream.slim",
    ] {
        assert!(caps.contains(&want), "missing capability '{want}' in {caps:?}");
    }

    // 4. Plain LAN HTTP cookie mint refused with 409 insecure_origin; localhost gets non-__Host- cookie; public HTTPS gets __Host- cookie
    let (lan_h, lan_b) = http_req(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: 192.168.1.50:7788\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    assert!(lan_h.starts_with("HTTP/1.1 409 Conflict"), "LAN HTTP must return 409: {lan_h} {lan_b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&lan_b).unwrap()["code"], "insecure_origin");
    assert!(!lan_h.to_ascii_lowercase().contains("set-cookie:"));

    let (loc_h, _) = http_req(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: localhost:7788\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    assert!(loc_h.starts_with("HTTP/1.1 200 OK"));
    let loc_sc = loc_h.lines().find(|l| l.to_ascii_lowercase().starts_with("set-cookie:")).unwrap();
    assert!(loc_sc.contains("peerswarm_session=") && !loc_sc.contains("__Host-") && !loc_sc.contains("Secure"));

    // Mint public HTTPS session with Tailscale identity headers
    let tok_body = r#"{"label":"TJ's Mac"}"#;
    let (tok_h, tok_b) = http_req(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nUser-Agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/131.0 Safari/537.36\r\nTailscale-User-Login: tj@example.com\r\nTailscale-User-Name: TJ\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        keys.operator_token,
        tok_body.len(),
        tok_body
    ));
    assert!(tok_h.starts_with("HTTP/1.1 200 OK"), "{tok_h} {tok_b}");
    let tok_sc_line = tok_h.lines().find(|l| l.to_ascii_lowercase().starts_with("set-cookie:")).unwrap();
    assert!(tok_sc_line.contains("__Host-peerswarm_session="));
    assert!(tok_sc_line.contains("Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=34560000"));
    let tok_cookie = extract_cookie(&tok_h);
    assert_eq!(tok_cookie.split_once('=').unwrap().1.len(), 43, "32 random bytes base64url = 43 chars");

    // 5. Cookie-only POST without X-PeerSwarm-Session: 1 -> 403 session_header_required
    let (no_hdr_h, no_hdr_b) = http_req(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(no_hdr_h.starts_with("HTTP/1.1 403 Forbidden"), "{no_hdr_h} {no_hdr_b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&no_hdr_b).unwrap()["code"], "session_header_required");

    // Helper to construct real ES256 WebAuthn registration authenticatorData + SPKI
    let sk = SigningKey::random(&mut OsRng);
    let vk = sk.verifying_key();
    let spki_der = vk.to_public_key_der().unwrap();
    let spki_b64 = URL_SAFE_NO_PAD.encode(spki_der.as_bytes());
    let pt = vk.to_encoded_point(false);
    let mut cose_key = vec![0xa5, 0x01, 0x02, 0x03, 0x26, 0x20, 0x01, 0x21, 0x58, 0x20];
    cose_key.extend_from_slice(&pt.x().unwrap()[..]);
    cose_key.extend_from_slice(&[0x22, 0x58, 0x20]);
    cose_key.extend_from_slice(&pt.y().unwrap()[..]);
    let raw_cred_id = b"cred-iphone-faceid-0001";
    let cred_id_b64 = URL_SAFE_NO_PAD.encode(raw_cred_id);

    let make_reg_auth_data = |rp_h: &[u8; 32], flags: u8, sign_cnt: u32| -> String {
        let mut ad = Vec::new();
        ad.extend_from_slice(rp_h);
        ad.push(flags);
        ad.extend_from_slice(&sign_cnt.to_be_bytes());
        ad.extend_from_slice(&[0u8; 16]); // aaguid
        ad.extend_from_slice(&(raw_cred_id.len() as u16).to_be_bytes());
        ad.extend_from_slice(raw_cred_id);
        ad.extend_from_slice(&cose_key);
        URL_SAFE_NO_PAD.encode(&ad)
    };

    // 6. Registration negative check: missing UV flag fails with 401 AND consumes challenge (replay -> 410)
    let reg_opt_body = r#"{"label":"TJ's iPhone"}"#;
    let (ro1_h, ro1_b) = http_req(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: {}\r\n\r\n{}",
        reg_opt_body.len(),
        reg_opt_body
    ));
    assert!(ro1_h.starts_with("HTTP/1.1 200 OK"), "{ro1_h} {ro1_b}");
    let ro1_v: serde_json::Value = serde_json::from_str(&ro1_b).unwrap();
    let ch1_id = ro1_v["challenge_id"].as_str().unwrap();
    let ch1 = ro1_v["public_key"]["challenge"].as_str().unwrap();
    let cdj1_b64 = URL_SAFE_NO_PAD.encode(
        serde_json::json!({"type":"webauthn.create","challenge":ch1,"origin":pub_origin}).to_string(),
    );
    // flags = 0x41 (UP + AT, missing UV 0x04!)
    let bad_reg_body = serde_json::json!({
        "challenge_id": ch1_id,
        "label": "TJ's iPhone",
        "credential": {
            "id": cred_id_b64,
            "rawId": cred_id_b64,
            "type": "public-key",
            "response": {
                "clientDataJSON": cdj1_b64,
                "authenticatorData": make_reg_auth_data(&rp_hash, 0x41, 5),
                "publicKey": spki_b64,
                "publicKeyAlgorithm": -7,
                "transports": ["internal", "hybrid"]
            }
        }
    })
    .to_string();
    let (rv_bad_h, rv_bad_b) = http_req(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: {}\r\n\r\n{}",
        bad_reg_body.len(),
        bad_reg_body
    ));
    assert!(rv_bad_h.starts_with("HTTP/1.1 401 Unauthorized"), "{rv_bad_h} {rv_bad_b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&rv_bad_b).unwrap()["code"], "verification_failed");

    // Replaying consumed challenge -> 410 challenge_expired
    let (rv_rep_h, rv_rep_b) = http_req(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: {}\r\n\r\n{}",
        bad_reg_body.len(),
        bad_reg_body
    ));
    assert!(rv_rep_h.starts_with("HTTP/1.1 410 Gone"), "{rv_rep_h} {rv_rep_b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&rv_rep_b).unwrap()["code"], "challenge_expired");

    // 7. Real valid ES256 registration (UP|UV|BE|BS|AT = 0x5d, signCount=5) -> 201 + fresh Set-Cookie
    let (ro2_h, ro2_b) = http_req(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: {}\r\n\r\n{}",
        reg_opt_body.len(),
        reg_opt_body
    ));
    assert!(ro2_h.starts_with("HTTP/1.1 200 OK"));
    let ro2_v: serde_json::Value = serde_json::from_str(&ro2_b).unwrap();
    let ch2_id = ro2_v["challenge_id"].as_str().unwrap();
    let ch2 = ro2_v["public_key"]["challenge"].as_str().unwrap();
    let cdj2_b64 = URL_SAFE_NO_PAD.encode(
        serde_json::json!({"type":"webauthn.create","challenge":ch2,"origin":pub_origin}).to_string(),
    );
    let ok_reg_body = serde_json::json!({
        "challenge_id": ch2_id,
        "label": "TJ's iPhone",
        "credential": {
            "id": cred_id_b64,
            "rawId": cred_id_b64,
            "type": "public-key",
            "response": {
                "clientDataJSON": cdj2_b64,
                "authenticatorData": make_reg_auth_data(&rp_hash, 0x5d, 5),
                "publicKey": spki_b64,
                "publicKeyAlgorithm": -7,
                "transports": ["internal", "hybrid"]
            }
        }
    })
    .to_string();
    let (rv_ok_h, rv_ok_b) = http_req(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nUser-Agent: Mozilla/5.0 (iPhone; CPU iPhone OS 18_0) Safari/604.1\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: {}\r\n\r\n{}",
        ok_reg_body.len(),
        ok_reg_body
    ));
    assert!(rv_ok_h.starts_with("HTTP/1.1 201 Created"), "{rv_ok_h} {rv_ok_b}");
    let rv_ok_v: serde_json::Value = serde_json::from_str(&rv_ok_b).unwrap();
    let pk_id = rv_ok_v["passkey"]["id"].as_str().unwrap().to_string();
    assert!(pk_id.starts_with("pk_"));
    assert_eq!(rv_ok_v["passkey"]["backed_up"], true);
    assert_eq!(rv_ok_v["session"]["via"], "passkey");

    // Duplicate registration of same credential -> 409 already_registered
    let (_, ro3_b) = http_req(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    let ro3_v: serde_json::Value = serde_json::from_str(&ro3_b).unwrap();
    assert_eq!(ro3_v["public_key"]["excludeCredentials"][0]["id"], cred_id_b64);
    let ch3_id = ro3_v["challenge_id"].as_str().unwrap();
    let ch3 = ro3_v["public_key"]["challenge"].as_str().unwrap();
    let cdj3_b64 = URL_SAFE_NO_PAD.encode(
        serde_json::json!({"type":"webauthn.create","challenge":ch3,"origin":pub_origin}).to_string(),
    );
    let dup_reg_body = serde_json::json!({
        "challenge_id": ch3_id,
        "credential": {
            "id": cred_id_b64,
            "rawId": cred_id_b64,
            "type": "public-key",
            "response": {
                "clientDataJSON": cdj3_b64,
                "authenticatorData": make_reg_auth_data(&rp_hash, 0x5d, 5),
                "publicKey": spki_b64,
                "publicKeyAlgorithm": -7
            }
        }
    })
    .to_string();
    let (dup_h, dup_b) = http_req(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tok_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: {}\r\n\r\n{}",
        dup_reg_body.len(),
        dup_reg_body
    ));
    assert!(dup_h.starts_with("HTTP/1.1 409 Conflict"), "{dup_h} {dup_b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&dup_b).unwrap()["code"], "already_registered");

    // 8. Real ES256 passkey login (signCount=6 > 5) -> 200 OK + fresh cookie
    let make_login_assertion = |challenge: &str, origin: &str, rp_h: &[u8; 32], flags: u8, sign_cnt: u32| -> serde_json::Value {
        let cdj_bytes = serde_json::json!({"type":"webauthn.get","challenge":challenge,"origin":origin})
            .to_string()
            .into_bytes();
        let mut ad = Vec::with_capacity(37);
        ad.extend_from_slice(rp_h);
        ad.push(flags);
        ad.extend_from_slice(&sign_cnt.to_be_bytes());
        let mut signed_msg = ad.clone();
        signed_msg.extend_from_slice(&auth::sha256_bytes(&cdj_bytes));
        let sig: Signature = sk.sign(&signed_msg);
        serde_json::json!({
            "id": cred_id_b64,
            "rawId": cred_id_b64,
            "type": "public-key",
            "response": {
                "clientDataJSON": URL_SAFE_NO_PAD.encode(&cdj_bytes),
                "authenticatorData": URL_SAFE_NO_PAD.encode(&ad),
                "signature": URL_SAFE_NO_PAD.encode(sig.to_der().as_bytes()),
                "userHandle": keys.webauthn_user_handle
            }
        })
    };

    let (lo_h, lo_b) = http_req(&format!(
        "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(lo_h.starts_with("HTTP/1.1 200 OK"), "{lo_h} {lo_b}");
    let login_cid_cookie = extract_cookie(&lo_h);
    assert!(login_cid_cookie.starts_with("__Host-peerswarm_login_cid="));
    let lo_v: serde_json::Value = serde_json::from_str(&lo_b).unwrap();
    assert_eq!(lo_v["public_key"]["allowCredentials"].as_array().unwrap().len(), 0);
    let login_body = serde_json::json!({
        "challenge_id": lo_v["challenge_id"],
        "credential": make_login_assertion(lo_v["public_key"]["challenge"].as_str().unwrap(), pub_origin, &rp_hash, 0x05, 6)
    })
    .to_string();
    let (lv_h, lv_b) = http_req(&format!(
        "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {login_cid_cookie}\r\nUser-Agent: Mozilla/5.0 (iPhone; CPU iPhone OS 18_0) Safari/604.1\r\nContent-Length: {}\r\n\r\n{}",
        login_body.len(),
        login_body
    ));
    assert!(lv_h.starts_with("HTTP/1.1 200 OK"), "{lv_h} {lv_b}");
    let pk_cookie = extract_cookie(&lv_h);
    assert!(pk_cookie.starts_with("__Host-peerswarm_session="));

    // 9. Sign-counter replay rejection (signCount=6 <= stored 6 -> 401 verification_failed)
    let (lo2_h, lo2_b) = http_req(&format!(
        "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {login_cid_cookie}\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(lo2_h.starts_with("HTTP/1.1 200 OK"), "{lo2_h} {lo2_b}");
    let lo2_v: serde_json::Value = serde_json::from_str(&lo2_b).unwrap();
    let replay_body = serde_json::json!({
        "challenge_id": lo2_v["challenge_id"],
        "credential": make_login_assertion(lo2_v["public_key"]["challenge"].as_str().unwrap(), pub_origin, &rp_hash, 0x05, 6)
    })
    .to_string();
    let (rep_h, rep_b) = http_req(&format!(
        "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {login_cid_cookie}\r\nContent-Length: {}\r\n\r\n{}",
        replay_body.len(),
        replay_body
    ));
    assert!(rep_h.starts_with("HTTP/1.1 401 Unauthorized"), "counter replay must fail: {rep_h} {rep_b}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&rep_b).unwrap()["code"], "verification_failed");

    // 10. Sliding cookie renewal (>1 day old renewed_at re-issues Set-Cookie)
    {
        let conn = open_workspace_db(&ws).unwrap();
        conn.execute(
            "UPDATE operator_sessions SET renewed_at = '2026-11-27T00:00:00Z' WHERE revoked_at IS NULL",
            [],
        )
        .unwrap();
    }
    let (ren_h, _) = http_req(&format!(
        "GET /api/auth/passkeys HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {pk_cookie}\r\n\r\n"
    ));
    assert!(ren_h.starts_with("HTTP/1.1 200 OK"));
    assert!(
        ren_h.contains("Set-Cookie: __Host-peerswarm_session=") && ren_h.contains("Max-Age=34560000"),
        "expected sliding renewal Set-Cookie, got:\n{ren_h}"
    );

    // 11. GET /api/auth/passkeys lists passkeys + active sessions (with current=true, never raw cookie)
    let (lp_h, lp_b) = http_req(&format!(
        "GET /api/auth/passkeys HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {pk_cookie}\r\n\r\n"
    ));
    assert!(lp_h.starts_with("HTTP/1.1 200 OK"));
    assert!(!lp_b.contains(pk_cookie.split_once('=').unwrap().1), "raw cookie MUST never appear in JSON");
    let lp_v: serde_json::Value = serde_json::from_str(&lp_b).unwrap();
    assert_eq!(lp_v["passkeys"][0]["id"], pk_id);
    assert_eq!(lp_v["passkeys"][0]["this_device"], true);
    let other_sid = lp_v["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["via"] == "token" && s["user_agent"] == "Mac · Chrome")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Revoke single other session -> 200, old token cookie immediately becomes 401
    let (rev_h, rev_b) = http_req(&format!(
        "POST /api/auth/sessions/{other_sid}/revoke HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {pk_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(rev_h.starts_with("HTTP/1.1 200 OK"), "{rev_h} {rev_b}");
    let (dead_tok_h, _) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {tok_cookie}\r\n\r\n"
    ));
    assert!(dead_tok_h.starts_with("HTTP/1.1 401 Unauthorized"));

    // 12. DELETE /api/auth/passkeys/<id> deletes passkey, revokes its sessions, clears cookie
    let (rm_h, rm_b) = http_req(&format!(
        "DELETE /api/auth/passkeys/{pk_id} HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {pk_cookie}\r\nX-PeerSwarm-Session: 1\r\n\r\n"
    ));
    assert!(rm_h.starts_with("HTTP/1.1 200 OK"), "{rm_h} {rm_b}");
    let rm_v: serde_json::Value = serde_json::from_str(&rm_b).unwrap();
    assert_eq!(rm_v["removed"], pk_id);
    assert_eq!(rm_v["logged_out"], true);
    assert!(rm_v["sessions_revoked"].as_u64().unwrap() >= 1);
    assert!(rm_h.contains("Max-Age=0"), "self passkey removal must clear cookie: {rm_h}");

    // Old passkey cookie is now revoked (401)
    let (dead_pk_h, _) = http_req(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {pk_cookie}\r\n\r\n"
    ));
    assert!(dead_pk_h.starts_with("HTTP/1.1 401 Unauthorized"));

    // Verify audit events emitted cleanly in events table
    let conn = open_workspace_db(&ws).unwrap();
    let kinds: Vec<String> = conn
        .prepare("SELECT DISTINCT kind FROM events WHERE kind LIKE 'auth.%'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .filter_map(|r| r.ok())
        .collect();
    for expected in [
        "auth.session.start",
        "auth.passkey.register",
        "auth.passkey.login",
        "auth.passkey.login_failed",
        "auth.passkey.remove",
        "auth.logout",
        "auth.session.denied",
    ] {
        assert!(kinds.contains(&expected.to_string()), "missing audit event '{expected}' in {kinds:?}");
    }

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_passkey_rate_limits_token_rotation_cli_auth_and_artifact_raw() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    use peerswarm::{auth, push, review, server, summarizer};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let mut ws = Workspace::discover(Some(&root)).unwrap();
    ws.config.dashboard.public_origin = Some("https://raptor.tailc49225.ts.net:7788".into());
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // Seed a dummy passkey so login/options returns 200 and login/verify can be rate-limit tested
    conn.execute(
        "INSERT INTO operator_passkeys (id, label, credential_id, public_key_spki, public_key_sec1, sign_count, transports_json, created_at)
         VALUES ('pk_deadbeef', 'Dummy', 'dummy-cred-id', 'spki', 'sec1', 0, '[]', '2026-11-29T12:00:00Z')",
        [],
    )
    .unwrap();

    // Seed a PNG image artifact and an SVG artifact
    let png_bytes: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01";
    let png_rel = "2026/11/29/shot.png";
    let png_abs = ws.data_dir.join(png_rel);
    std::fs::create_dir_all(png_abs.parent().unwrap()).unwrap();
    std::fs::write(&png_abs, png_bytes).unwrap();
    let svg_rel = "2026/11/29/diagram.svg";
    std::fs::write(ws.data_dir.join(svg_rel), "<svg><script>alert(1)</script></svg>").unwrap();

    // Seed a review summary with explicit verdict (§1.1)
    let rv = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "agy",
            reviewer_spec: "claude",
            requested_tier: "standard",
            branch: Some("work/agy/dashboard-passkey-server"),
            head_sha: None,
            item_id: None,
            merge_id: None,
            artifact_path: None,
            summary: "Looks clean",
            engine: "auto",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    let rev_id = rv.reviews[0].id;
    summarizer::upsert_summary_full_v2(
        &conn,
        "review",
        &rev_id.to_string(),
        "h-verdict",
        "Approved cleanly",
        "All checks passed.",
        Some("approved"),
        &["ES256 verified".into(), "No leaks".into(), "Ready".into()],
        &["passkey".into(), "auth".into()],
        Some("Ship it"),
        Some("review report"),
        false,
        "deepseek-v4-flash",
    )
    .unwrap();
    drop(conn);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() { buf[split + 4..].to_vec() } else { Vec::new() };
        (h, b)
    };
    let pub_host = "raptor.tailc49225.ts.net:7788";
    let pub_origin = "https://raptor.tailc49225.ts.net:7788";

    // 1. Raw image artifact serving (`artifact.raw`): PNG -> 200 image/png + nosniff; SVG raw=1 -> 400!
    let (png_h, png_b) = http_raw(&format!(
        "GET /api/artifact?path={png_rel}&raw=1 HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(png_h.starts_with("HTTP/1.1 200 OK"), "{png_h}");
    assert!(png_h.contains("Content-Type: image/png"));
    assert!(png_h.contains("X-Content-Type-Options: nosniff"));
    assert!(png_h.contains("Content-Disposition: inline"));
    assert_eq!(png_b.as_slice(), png_bytes);

    let (svg_raw_h, _) = http_raw(&format!(
        "GET /api/artifact?path={svg_rel}&raw=1 HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(svg_raw_h.starts_with("HTTP/1.1 400 Bad Request"), "SVG raw=1 must be rejected: {svg_raw_h}");

    let (svg_txt_h, svg_txt_b) = http_raw(&format!(
        "GET /api/artifact?path={svg_rel} HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(svg_txt_h.starts_with("HTTP/1.1 200 OK"));
    assert!(svg_txt_h.contains("Content-Type: application/json"));
    assert!(String::from_utf8_lossy(&svg_txt_b).contains("<svg>"));

    // 2. Review summary exposes `verdict`
    let (sum_h, sum_b) = http_raw(&format!(
        "GET /api/summary?kind=review&id={rev_id} HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(sum_h.starts_with("HTTP/1.1 200 OK"));
    let sum_v: serde_json::Value = serde_json::from_slice(&sum_b).unwrap();
    assert_eq!(sum_v["verdict"], "approved");

    // 3. Mint a valid session, then rotate operator token -> revokes all sessions while passkeys stay!
    let (s_h, _) = http_raw(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    assert!(s_h.starts_with("HTTP/1.1 200 OK"));
    let old_cookie = s_h
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .unwrap()
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .split(';')
        .next()
        .unwrap()
        .trim()
        .to_string();

    let (new_keys, rev_n) = {
        let conn = open_workspace_db(&ws).unwrap();
        push::rotate_operator_token(&ws, &conn).unwrap()
    };
    assert_ne!(new_keys.operator_token, keys.operator_token);
    assert_eq!(rev_n, 1);

    // Old cookie & old token are now 401; new token is 200; passkey still exists!
    let (old_ck_h, _) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {old_cookie}\r\n\r\n"
    ));
    assert!(old_ck_h.starts_with("HTTP/1.1 401 Unauthorized"));
    let (old_tk_h, _) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        keys.operator_token
    ));
    assert!(old_tk_h.starts_with("HTTP/1.1 401 Unauthorized"));
    let (new_tk_h, _) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        new_keys.operator_token
    ));
    assert!(new_tk_h.starts_with("HTTP/1.1 200 OK"));
    {
        let conn = open_workspace_db(&ws).unwrap();
        assert_eq!(auth::list_passkeys_raw(&conn).unwrap().len(), 1, "passkeys must survive token rotation");
    }

    // 4. Rate limit: 5 failed login/verify -> 429 rate_limited + Retry-After + auth.passkey.locked
    let mut rl_login_cid = String::new();
    for attempt in 1..=5 {
        let cookie_line = if rl_login_cid.is_empty() {
            String::new()
        } else {
            format!("Cookie: {rl_login_cid}\r\n")
        };
        let (opt_h, opt_b) = http_raw(&format!(
            "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\n{cookie_line}Content-Length: 2\r\n\r\n{{}}"
        ));
        assert!(opt_h.starts_with("HTTP/1.1 200 OK"), "{opt_h}");
        if rl_login_cid.is_empty() {
            rl_login_cid = opt_h
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
                .unwrap()
                .split_once(':')
                .unwrap()
                .1
                .trim()
                .split(';')
                .next()
                .unwrap()
                .to_string();
        }
        let opt_v: serde_json::Value = serde_json::from_slice(&opt_b).unwrap();
        let bad_cdj = URL_SAFE_NO_PAD.encode(
            serde_json::json!({"type":"webauthn.get","challenge":opt_v["public_key"]["challenge"],"origin":"https://wrong.origin"}).to_string(),
        );
        let body = serde_json::json!({
            "challenge_id": opt_v["challenge_id"],
            "credential": {
                "id": "dummy-cred-id",
                "response": {
                    "clientDataJSON": bad_cdj,
                    "authenticatorData": URL_SAFE_NO_PAD.encode([0u8; 37]),
                    "signature": URL_SAFE_NO_PAD.encode([0u8; 8])
                }
            }
        })
        .to_string();
        let (h, b) = http_raw(&format!(
            "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {rl_login_cid}\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        ));
        if attempt < 5 {
            assert!(h.starts_with("HTTP/1.1 401 Unauthorized"), "attempt {attempt}: {h}");
        } else {
            assert!(h.starts_with("HTTP/1.1 429 Too Many Requests"), "5th failure must lock: {h}");
            assert!(h.contains("Retry-After:"));
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&b).unwrap()["code"], "rate_limited");
        }
    }

    // 5. Rate limit: 10 wrong tokens on POST /api/operator/session -> 429 (while GET with valid token still works!)
    for attempt in 1..=10 {
        let (h, b) = http_raw(&format!(
            "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: wrong-tok-{attempt}\r\nContent-Length: 2\r\n\r\n{{}}"
        ));
        if attempt < 10 {
            assert!(h.starts_with("HTTP/1.1 401 Unauthorized"), "tok attempt {attempt}: {h}");
        } else {
            assert!(h.starts_with("HTTP/1.1 429 Too Many Requests"), "10th wrong token must lock: {h}");
            assert!(h.contains("Retry-After:"));
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&b).unwrap()["code"], "rate_limited");
        }
    }
    let (cli_ok_h, _) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
        new_keys.operator_token
    ));
    assert!(cli_ok_h.starts_with("HTTP/1.1 200 OK"), "CLI X-Operator-Token GETs must not be locked out");

    // 6. Rate limit: 20/min strictly per login_cid cookie on POST /api/auth/passkey/login/options
    // (we already used 5 with rl_login_cid above -> 16 more with rl_login_cid hits 429, while a
    // different browser without rl_login_cid on the SAME 127.0.0.1 still gets 200 OK!)
    let mut got_429 = false;
    for _ in 0..17 {
        let (h, b) = http_raw(&format!(
            "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {rl_login_cid}\r\nContent-Length: 2\r\n\r\n{{}}"
        ));
        if h.starts_with("HTTP/1.1 429 Too Many Requests") {
            assert!(h.contains("Retry-After:"));
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&b).unwrap()["code"], "rate_limited");
            got_429 = true;
            break;
        }
    }
    assert!(got_429, "expected 429 after 20 login/options calls for the same login_cid in 1 min");
    let (other_browser_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(
        other_browser_h.starts_with("HTTP/1.1 200 OK"),
        "a fresh browser on 127.0.0.1 must NOT be 429'd by another login_cid: {other_browser_h}"
    );

    // 7. POST /api/auth/logout is safe to repeat even unauthenticated
    let (lo_unauth_h, lo_unauth_b) = http_raw(&format!(
        "POST /api/auth/logout HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(lo_unauth_h.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&lo_unauth_b).unwrap()["sessions_revoked"], 0);

    // 8. CLI escape hatch (`peerswarm auth passkeys remove pk_deadbeef` & `sessions --revoke-all`)
    {
        let conn = open_workspace_db(&ws).unwrap();
        let (rm_v, _) = auth::remove_passkey(&ws, &conn, "pk_deadbeef", None, None).unwrap();
        assert_eq!(rm_v["removed"], "pk_deadbeef");
        assert!(auth::list_passkeys_raw(&conn).unwrap().is_empty());
    }

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_review38_security_hardening_rate_limits_sse_revoke_atomic_keys_push_and_cbor() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    use p256::ecdsa::signature::Signer;
    use p256::ecdsa::{Signature, SigningKey};
    use p256::pkcs8::EncodePublicKey;
    use peerswarm::{auth, push, server};
    use rand::rngs::OsRng;
    use rusqlite::params;
    use sha2::{Digest, Sha256};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let cfg = std::fs::read_to_string(root.join("peerswarm.toml")).unwrap();
    let with_pub = format!(
        "{cfg}\n[dashboard]\npublic_origin = \"https://raptor.tailc49225.ts.net:7788\"\n"
    );
    std::fs::write(root.join("peerswarm.toml"), with_pub).unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // --- [I3] Corrupted existing operator_keys.json MUST fail closed without regenerating ---
    let keys_path = push::operator_keys_path(&ws);
    let saved_keys_raw = std::fs::read_to_string(&keys_path).unwrap();
    std::fs::write(&keys_path, "{ truncated json").unwrap();
    assert!(
        push::ensure_operator_keys(&ws).is_err(),
        "I3: corrupted operator_keys.json must fail closed"
    );
    assert_eq!(
        std::fs::read_to_string(&keys_path).unwrap(),
        "{ truncated json",
        "I3: corrupted operator_keys.json must NOT be overwritten/regenerated"
    );
    std::fs::write(&keys_path, &saved_keys_raw).unwrap();

    // Seed a dummy push sink & subscription so I4 security pushes trigger end-to-end
    let push_sink = TcpListener::bind("127.0.0.1:0").unwrap();
    let push_addr = push_sink.local_addr().unwrap();
    let push_stop = Arc::new(AtomicBool::new(false));
    let push_stop_bg = Arc::clone(&push_stop);
    let _push_sink_handle = thread::spawn(move || {
        let _ = push_sink.set_nonblocking(true);
        while !push_stop_bg.load(Ordering::Relaxed) {
            if let Ok((mut s, _)) = push_sink.accept() {
                let mut buf = [0u8; 4096];
                let _ = s.set_read_timeout(Some(Duration::from_millis(200)));
                let _ = s.read(&mut buf);
                let _ = s.write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
            } else {
                thread::sleep(Duration::from_millis(20));
            }
        }
    });
    {
        let conn = open_workspace_db(&ws).unwrap();
        let p256_sk = SigningKey::random(&mut OsRng);
        let p256dh = URL_SAFE_NO_PAD.encode(p256_sk.verifying_key().to_encoded_point(false).as_bytes());
        let auth_sec = URL_SAFE_NO_PAD.encode([7u8; 16]);
        conn.execute(
            "INSERT INTO push_subscriptions (endpoint, p256dh, auth, user_agent, created_at)
             VALUES (?1, ?2, ?3, 'test-sink', ?4)",
            params![
                format!("http://127.0.0.1:{}/push", push_addr.port()),
                p256dh,
                auth_sec,
                peerswarm::models::now_iso()
            ],
        )
        .unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() { buf[split + 4..].to_vec() } else { Vec::new() };
        (h, b)
    };
    let pub_host = "raptor.tailc49225.ts.net:7788";
    let pub_origin = "https://raptor.tailc49225.ts.net:7788";
    let rp_id = "raptor.tailc49225.ts.net";
    let rp_hash = Sha256::digest(rp_id.as_bytes());

    let build_cose = |sk: &SigningKey| -> Vec<u8> {
        let pt = sk.verifying_key().to_encoded_point(false);
        let mut cose = vec![0xa5, 0x01, 0x02, 0x03, 0x26, 0x20, 0x01, 0x21, 0x58, 0x20];
        cose.extend_from_slice(&pt.x().unwrap()[..]);
        cose.extend_from_slice(&[0x22, 0x58, 0x20]);
        cose.extend_from_slice(&pt.y().unwrap()[..]);
        cose
    };

    let build_reg_auth_data = |cred_id: &[u8], sign_count: u32, sk: &SigningKey| -> Vec<u8> {
        let mut ad = Vec::new();
        ad.extend_from_slice(&rp_hash);
        ad.push(0x01 | 0x04 | 0x40); // UP | UV | AT
        ad.extend_from_slice(&sign_count.to_be_bytes());
        ad.extend_from_slice(&[0u8; 16]); // AAGUID
        ad.extend_from_slice(&(cred_id.len() as u16).to_be_bytes());
        ad.extend_from_slice(cred_id);
        ad.extend_from_slice(&build_cose(sk));
        ad
    };

    let build_login_verify_body = |challenge_id: &str,
                                   challenge_b64: &str,
                                   cred_id_b64: &str,
                                   sign_count: u32,
                                   sk: &SigningKey|
     -> String {
        let cdj = serde_json::json!({
            "type": "webauthn.get",
            "challenge": challenge_b64,
            "origin": pub_origin,
            "crossOrigin": false
        })
        .to_string();
        let mut ad = Vec::new();
        ad.extend_from_slice(&rp_hash);
        ad.push(0x01 | 0x04); // UP | UV
        ad.extend_from_slice(&sign_count.to_be_bytes());
        let cdj_hash = Sha256::digest(cdj.as_bytes());
        let mut msg = Vec::with_capacity(ad.len() + 32);
        msg.extend_from_slice(&ad);
        msg.extend_from_slice(&cdj_hash);
        let sig: Signature = sk.sign(&msg);
        serde_json::json!({
            "challenge_id": challenge_id,
            "credential": {
                "id": cred_id_b64,
                "response": {
                    "clientDataJSON": URL_SAFE_NO_PAD.encode(cdj.as_bytes()),
                    "authenticatorData": URL_SAFE_NO_PAD.encode(&ad),
                    "signature": URL_SAFE_NO_PAD.encode(sig.to_der().as_bytes()),
                    "userHandle": keys.webauthn_user_handle,
                }
            }
        })
        .to_string()
    };

    // --- [I4] Push on EVERY token-based session start (even identical User-Agent & label!) ---
    let push_before = auth::security_push_queued_count(&ws);
    let ua_iphone = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) Safari/604.1";
    let tok_body = r#"{"label":"TJ iPhone"}"#;
    let (s1_h, _) = http_raw(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nUser-Agent: {ua_iphone}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{tok_body}",
        keys.operator_token,
        tok_body.len()
    ));
    assert!(s1_h.starts_with("HTTP/1.1 200 OK"), "{s1_h}");
    assert_eq!(auth::security_push_queued_count(&ws), push_before + 1);

    // Second token sign-in with the EXACT SAME UA & label MUST still queue a security push!
    let (s2_h, _) = http_raw(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nUser-Agent: {ua_iphone}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{tok_body}",
        keys.operator_token,
        tok_body.len()
    ));
    assert!(s2_h.starts_with("HTTP/1.1 200 OK"), "{s2_h}");
    assert_eq!(
        auth::security_push_queued_count(&ws),
        push_before + 2,
        "I4: second token sign-in with identical UA must still push"
    );

    // --- [N1] Crafted 2^64 CBOR attestationObject returns 400 without panicking ---
    let (_, ro_b) = http_raw(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    let ro_v: serde_json::Value = serde_json::from_slice(&ro_b).unwrap();
    let crafted_cbor = [0x5bu8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
    let cdj_n1 = serde_json::json!({
        "type": "webauthn.create",
        "challenge": ro_v["public_key"]["challenge"],
        "origin": pub_origin,
        "crossOrigin": false
    })
    .to_string();
    let n1_body = serde_json::json!({
        "challenge_id": ro_v["challenge_id"],
        "credential": {
            "id": "cred-n1",
            "response": {
                "clientDataJSON": URL_SAFE_NO_PAD.encode(cdj_n1.as_bytes()),
                "attestationObject": URL_SAFE_NO_PAD.encode(crafted_cbor),
            }
        }
    })
    .to_string();
    let (n1_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{n1_body}",
        keys.operator_token,
        n1_body.len()
    ));
    assert!(
        n1_h.starts_with("HTTP/1.1 400 Bad Request"),
        "N1: crafted CBOR must return 400 without panicking, got: {n1_h}"
    );

    // --- [N5] Register with mismatched client SPKI vs attested COSE key MUST fail (401) ---
    let sk_real = SigningKey::random(&mut OsRng);
    let sk_other = SigningKey::random(&mut OsRng);
    let cred_id_raw = b"cred-r38-main-key";
    let cred_id_b64 = URL_SAFE_NO_PAD.encode(cred_id_raw);
    let (_, ro_n5_b) = http_raw(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    let ro_n5_v: serde_json::Value = serde_json::from_slice(&ro_n5_b).unwrap();
    let cdj_n5 = serde_json::json!({
        "type": "webauthn.create",
        "challenge": ro_n5_v["public_key"]["challenge"],
        "origin": pub_origin,
        "crossOrigin": false
    })
    .to_string();
    let wrong_spki_b64 = URL_SAFE_NO_PAD.encode(
        sk_other
            .verifying_key()
            .to_public_key_der()
            .unwrap()
            .as_bytes(),
    );
    let n5_body = serde_json::json!({
        "challenge_id": ro_n5_v["challenge_id"],
        "credential": {
            "id": cred_id_b64,
            "response": {
                "clientDataJSON": URL_SAFE_NO_PAD.encode(cdj_n5.as_bytes()),
                "authenticatorData": URL_SAFE_NO_PAD.encode(build_reg_auth_data(cred_id_raw, 5, &sk_real)),
                "publicKey": wrong_spki_b64,
            }
        }
    })
    .to_string();
    let (n5_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{n5_body}",
        keys.operator_token,
        n5_body.len()
    ));
    assert!(
        n5_h.starts_with("HTTP/1.1 401 Unauthorized"),
        "N5: mismatched SPKI must be rejected, got: {n5_h}"
    );

    // --- [N3] Register challenge survives a flood of 18 open login/options requests ---
    let (_, ro_ok_b) = http_raw(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    let ro_ok_v: serde_json::Value = serde_json::from_slice(&ro_ok_b).unwrap();

    // Register a first passkey cleanly with initial sign_count = 5 (for N4 + I1 tests)
    let cdj_ok = serde_json::json!({
        "type": "webauthn.create",
        "challenge": ro_ok_v["public_key"]["challenge"],
        "origin": pub_origin,
        "crossOrigin": false
    })
    .to_string();
    let reg_ok_body = serde_json::json!({
        "challenge_id": ro_ok_v["challenge_id"],
        "label": "R38 Key",
        "credential": {
            "id": cred_id_b64,
            "response": {
                "clientDataJSON": URL_SAFE_NO_PAD.encode(cdj_ok.as_bytes()),
                "authenticatorData": URL_SAFE_NO_PAD.encode(build_reg_auth_data(cred_id_raw, 5, &sk_real)),
            }
        }
    })
    .to_string();
    let (reg_ok_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{reg_ok_body}",
        keys.operator_token,
        reg_ok_body.len()
    ));
    assert!(reg_ok_h.starts_with("HTTP/1.1 201 Created"), "{reg_ok_h}");

    // Now test N3 + Review #56 I2:
    // 1) Issue a pending register challenge AND a pending operator login challenge on 127.0.0.1.
    // 2) Flood 25 cookieless login/options from 127.0.0.1 (simulating tailscale serve shared loopback!).
    // 3) Confirm NEITHER the register challenge NOR the operator's login challenge is evicted or 429'd!
    let extract_set_cookie_pair = |hdr: &str| -> String {
        hdr.lines()
            .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
            .unwrap()
            .split_once(':')
            .unwrap()
            .1
            .trim()
            .split(';')
            .next()
            .unwrap()
            .to_string()
    };
    let (_, ro_n3_b) = http_raw(&format!(
        "POST /api/auth/passkey/register/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    let ro_n3_v: serde_json::Value = serde_json::from_slice(&ro_n3_b).unwrap();

    // Operator fetches a login challenge BEFORE the 25-request 127.0.0.1 flood (Review #56 I2)
    let (op_pre_h, op_pre_b) = http_raw(&format!(
        "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(op_pre_h.starts_with("HTTP/1.1 200 OK"), "{op_pre_h}");
    let op_pre_cid = extract_set_cookie_pair(&op_pre_h);
    let op_pre_v: serde_json::Value = serde_json::from_slice(&op_pre_b).unwrap();

    // Attacker sends 25 cookieless login/options from 127.0.0.1 without operator's login_cid cookie
    for _ in 0..25 {
        let (lh, _) = http_raw(&format!(
            "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nTailscale-User-Login: flood@tailnet\r\nContent-Length: 2\r\n\r\n{{}}"
        ));
        assert!(lh.starts_with("HTTP/1.1 200 OK"), "{lh}");
    }
    let cdj_n3_bad = serde_json::json!({
        "type": "webauthn.create",
        "challenge": "wrong-challenge-proves-not-410",
        "origin": pub_origin
    })
    .to_string();
    let n3_verify = serde_json::json!({
        "challenge_id": ro_n3_v["challenge_id"],
        "credential": {
            "id": "x",
            "response": { "clientDataJSON": URL_SAFE_NO_PAD.encode(cdj_n3_bad.as_bytes()) }
        }
    })
    .to_string();
    let (n3_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/register/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{n3_verify}",
        keys.operator_token,
        n3_verify.len()
    ));
    assert!(
        n3_h.starts_with("HTTP/1.1 401 Unauthorized"),
        "N3: register challenge must not be evicted by login flood (expected 401, not 410): {n3_h}"
    );

    // Review #56 I2: Attacker trying to use operator's pre-flood challenge WITHOUT operator's
    // login_cid cookie gets 410 (and does NOT consume operator's challenge!).
    let hijack_body = build_login_verify_body(
        op_pre_v["challenge_id"].as_str().unwrap(),
        op_pre_v["public_key"]["challenge"].as_str().unwrap(),
        &cred_id_b64,
        0,
        &sk_real,
    );
    let (hijack_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nContent-Length: {}\r\n\r\n{hijack_body}",
        hijack_body.len()
    ));
    assert!(
        hijack_h.starts_with("HTTP/1.1 410 Gone"),
        "I2: verify without matching login_cid cookie must return 410: {hijack_h}"
    );

    // --- [N4] Counter drop 5 -> 0 MUST be rejected (401) using the operator's pre-flood challenge
    // (which also proves the 25-request 127.0.0.1 flood did NOT evict op_pre_v!) ---
    let (n4_zero_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {op_pre_cid}\r\nTailscale-User-Login: tj@tailnet\r\nContent-Length: {}\r\n\r\n{hijack_body}",
        hijack_body.len()
    ));
    assert!(
        n4_zero_h.starts_with("HTTP/1.1 401 Unauthorized"),
        "N4 + I2: counter 5 -> 0 with matching login_cid must return 401 (proving pre-flood challenge survived!): {n4_zero_h}"
    );

    // --- [I1 / Review #43] Bulletproof per-peer rate limiting (credential-first + header-spray proof) ---
    // N4 above was already failure #1 on 127.0.0.1, so 4 more bad assertions lock 127.0.0.1 (5th = 429)
    for attempt in 2..=6 {
        let (opt_h, opt_b) = http_raw(&format!(
            "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nTailscale-User-Login: attacker-{attempt}@tailnet\r\nContent-Length: 2\r\n\r\n{{}}"
        ));
        assert!(opt_h.starts_with("HTTP/1.1 200 OK"), "{opt_h}");
        let att_cid = extract_set_cookie_pair(&opt_h);
        let opt_v: serde_json::Value = serde_json::from_slice(&opt_b).unwrap();
        let bad_body = build_login_verify_body(
            opt_v["challenge_id"].as_str().unwrap(),
            opt_v["public_key"]["challenge"].as_str().unwrap(),
            &cred_id_b64,
            6,
            &sk_other, // wrong signing key!
        );
        let (h, _) = http_raw(&format!(
            "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {att_cid}\r\nTailscale-User-Login: attacker-{attempt}@tailnet\r\nContent-Length: {}\r\n\r\n{bad_body}",
            bad_body.len()
        ));
        if attempt < 5 {
            assert!(h.starts_with("HTTP/1.1 401 Unauthorized"), "attacker attempt {attempt}: {h}");
        } else {
            assert!(h.starts_with("HTTP/1.1 429 Too Many Requests"), "attempt {attempt} must be locked: {h}");
        }
    }

    // Attacker sprays 15 wrong tokens with fresh spoofed Tailscale-User-Login headers (including tj@tailnet!):
    // 1..9 -> 401, 10..15 -> 429 (ZERO evasion via header spoofing!)
    for attempt in 1..=15 {
        let spoof = if attempt == 10 {
            "tj@tailnet".to_string()
        } else {
            format!("spray-{attempt}@tailnet")
        };
        let (h, _) = http_raw(&format!(
            "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nTailscale-User-Login: {spoof}\r\nX-Operator-Token: bad-{attempt}\r\nContent-Length: 2\r\n\r\n{{}}"
        ));
        if attempt < 10 {
            assert!(h.starts_with("HTTP/1.1 401 Unauthorized"), "spray {attempt}: {h}");
        } else {
            assert!(h.starts_with("HTTP/1.1 429 Too Many Requests"), "spray {attempt} must stay locked: {h}");
        }
    }

    // Meanwhile the real operator on the EXACT SAME locked 127.0.0.1 + tj@tailnet SUCCEEDS
    // for BOTH a valid passkey assertion (counter 6) AND the valid operator token (credential-first)!
    let push_before_pk_login = auth::security_push_queued_count(&ws);
    let (tj_opt_h, tj_opt_b) = http_raw(&format!(
        "POST /api/auth/passkey/login/options HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {op_pre_cid}\r\nTailscale-User-Login: tj@tailnet\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(tj_opt_h.starts_with("HTTP/1.1 200 OK"), "I1+I2: tj login/options must succeed: {tj_opt_h}");
    let tj_opt_v: serde_json::Value = serde_json::from_slice(&tj_opt_b).unwrap();
    let ok_login_body = build_login_verify_body(
        tj_opt_v["challenge_id"].as_str().unwrap(),
        tj_opt_v["public_key"]["challenge"].as_str().unwrap(),
        &cred_id_b64,
        6,
        &sk_real,
    );
    let (tj_ver_h, _) = http_raw(&format!(
        "POST /api/auth/passkey/login/verify HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {op_pre_cid}\r\nTailscale-User-Login: tj@tailnet\r\nContent-Length: {}\r\n\r\n{ok_login_body}",
        ok_login_body.len()
    ));
    assert!(
        tj_ver_h.starts_with("HTTP/1.1 200 OK"),
        "I1/N4: tj passkey login with counter 6 must succeed despite attacker lockout: {tj_ver_h}"
    );
    assert_eq!(
        auth::security_push_queued_count(&ws),
        push_before_pk_login,
        "I4: already-registered passkey login stays quiet"
    );
    let tj_cookie = tj_ver_h
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .unwrap()
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .split(';')
        .next()
        .unwrap()
        .trim()
        .to_string();

    let (tj_tok_h, _) = http_raw(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nTailscale-User-Login: tj@tailnet\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    assert!(
        tj_tok_h.starts_with("HTTP/1.1 200 OK"),
        "I1: tj token session must succeed despite attacker lockout: {tj_tok_h}"
    );

    // --- [I2] Revoking a session immediately closes its open SSE stream ---
    let mut sse_stream = TcpStream::connect(addr).unwrap();
    sse_stream
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    sse_stream
        .write_all(
            format!(
                "GET /api/stream HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {tj_cookie}\r\n\r\n"
            )
            .as_bytes(),
        )
        .unwrap();
    let mut sse_reader = BufReader::new(sse_stream);
    let mut got_snapshot = false;
    for _ in 0..40 {
        let mut line = String::new();
        let n = sse_reader.read_line(&mut line).unwrap();
        assert!(n > 0, "SSE stream closed prematurely before initial snapshot");
        if line.starts_with("event: snapshot") {
            got_snapshot = true;
            break;
        }
    }
    assert!(got_snapshot, "expected initial SSE snapshot frame");

    // Revoke TJ's session via logout
    let (lo_h, _) = http_raw(&format!(
        "POST /api/auth/logout HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nCookie: {tj_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Length: 2\r\n\r\n{{}}"
    ));
    assert!(lo_h.starts_with("HTTP/1.1 200 OK"), "{lo_h}");
    ver.fetch_add(1, Ordering::Relaxed);

    // Drain any already-buffered initial frame lines and verify stream hits clean EOF (n == 0)!
    let mut reached_eof = false;
    let deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline {
        let mut line = String::new();
        match sse_reader.read_line(&mut line) {
            Ok(0) => {
                reached_eof = true;
                break;
            }
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    assert!(
        reached_eof,
        "I2: revoking a session must promptly close its open /api/stream SSE connection"
    );

    // --- [N2] Out-of-band token rotation revokes ONLY stale sessions, preserving post-rotation sessions ---
    let (old_s_h, _) = http_raw(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nTailscale-User-Login: n2@tailnet\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        keys.operator_token
    ));
    assert!(old_s_h.starts_with("HTTP/1.1 200 OK"));
    let old_s_cookie = old_s_h
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .unwrap()
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .split(';')
        .next()
        .unwrap()
        .trim()
        .to_string();

    // Rotate token out-of-band in operator_keys.json WITHOUT calling revoke_all_sessions
    let mut rotated_keys = keys.clone();
    rotated_keys.operator_token = "00112233445566778899aabb".to_string();
    std::fs::write(&keys_path, serde_json::to_string_pretty(&rotated_keys).unwrap()).unwrap();

    // Mint a fresh session under the NEW token
    let (new_s_h, _) = http_raw(&format!(
        "POST /api/operator/session HTTP/1.1\r\nHost: {pub_host}\r\nOrigin: {pub_origin}\r\nTailscale-User-Login: n2@tailnet\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
        rotated_keys.operator_token
    ));
    assert!(new_s_h.starts_with("HTTP/1.1 200 OK"));
    let new_s_cookie = new_s_h
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .unwrap()
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .split(';')
        .next()
        .unwrap()
        .trim()
        .to_string();

    // Presenting the stale pre-rotation cookie triggers lazy revocation (401)
    let (stale_h, _) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {old_s_cookie}\r\n\r\n"
    ));
    assert!(stale_h.starts_with("HTTP/1.1 401 Unauthorized"));

    // Post-rotation session MUST STILL BE VALID (200 OK)!
    let (fresh_h, _) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: {pub_host}\r\nCookie: {new_s_cookie}\r\n\r\n"
    ));
    assert!(
        fresh_h.starts_with("HTTP/1.1 200 OK"),
        "N2: out-of-band token rotation check must preserve post-rotation sessions: {fresh_h}"
    );

    // --- [Review #43 N4] Token-authenticated SSE stream closes immediately upon token rotation ---
    let mut tok_sse = TcpStream::connect(addr).unwrap();
    tok_sse
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    tok_sse
        .write_all(
            format!(
                "GET /api/stream HTTP/1.1\r\nHost: {pub_host}\r\nX-Operator-Token: {}\r\n\r\n",
                rotated_keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
    let mut tok_reader = BufReader::new(tok_sse);
    let mut got_tok_snap = false;
    for _ in 0..40 {
        let mut line = String::new();
        let n = tok_reader.read_line(&mut line).unwrap();
        assert!(n > 0, "token SSE stream closed before initial snapshot");
        if line.starts_with("event: snapshot") {
            got_tok_snap = true;
            break;
        }
    }
    assert!(got_tok_snap, "expected initial snapshot on token SSE stream");

    // Rotate operator token -> open token SSE stream MUST hit clean EOF!
    {
        let conn = open_workspace_db(&ws).unwrap();
        push::rotate_operator_token(&ws, &conn).unwrap();
    }
    ver.fetch_add(1, Ordering::Relaxed);
    let mut tok_eof = false;
    let deadline2 = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline2 {
        let mut line = String::new();
        match tok_reader.read_line(&mut line) {
            Ok(0) => {
                tok_eof = true;
                break;
            }
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    assert!(
        tok_eof,
        "Review #43 N4: rotating operator token must close open token-authenticated SSE streams"
    );

    push_stop.store(true, Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_budget_notices_hysteresis_transitions_and_read_dismissal() {
    use chrono::{Duration as ChronoDuration, Utc};
    use peerswarm::{accounts, push, server, usage};
    use rusqlite::params;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let cfg = std::fs::read_to_string(root.join("peerswarm.toml")).unwrap();
    let extended = format!(
        "{cfg}\n[[peers.claude.accounts]]\nid = \"tpurtell\"\nplan_usd = 200\n\n[[peers.claude.accounts]]\nid = \"vimoin\"\nplan_usd = 200\n"
    );
    std::fs::write(root.join("peerswarm.toml"), extended).unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    let future_reset = (Utc::now() + ChronoDuration::days(2))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let set_acct = |peer: &str,
                    acc: &str,
                    weekly: Option<f64>,
                    five_h: Option<f64>,
                    credits: Option<f64>,
                    exhausted: bool| {
        conn.execute(
            "UPDATE accounts
             SET weekly_remaining_pct = ?1,
                 five_hour_remaining_pct = ?2,
                 credits_balance = ?3,
                 exhausted = ?4,
                 weekly_resets_at = ?5,
                 last_checked_at = ?6
             WHERE peer_id = ?7 AND account_id = ?8",
            params![
                weekly,
                five_h,
                credits,
                if exhausted { 1 } else { 0 },
                future_reset,
                peerswarm::models::now_iso(),
                peer,
                acc
            ],
        )
        .unwrap();
    };

    // 1. Baseline observation: NEVER emits notices even if starting with credits or low quota
    set_acct("codex", "default", Some(100.0), Some(100.0), Some(500.0), false);
    set_acct("claude", "tpurtell", Some(80.0), Some(80.0), None, false);
    set_acct("claude", "vimoin", Some(90.0), Some(90.0), None, false);
    let n0 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert!(n0.is_empty(), "baseline observation must emit 0 notices, got: {n0:?}");

    let rep0 = usage::compute_budget_report(&ws, &conn).unwrap();
    let codex0 = &rep0.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert!(!codex0.consuming_credits);
    assert_eq!(codex0.budget_state, "healthy");

    // 2. Credit jitter (< 0.5) must NOT trigger credits_started
    set_acct("codex", "default", Some(95.0), Some(95.0), Some(499.8), false);
    let n_jitter = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert!(n_jitter.is_empty(), "0.2 credit jitter must not fire: {n_jitter:?}");

    // 3. Real credit drop (>= 0.5): fires `credits_started` (warn) ONCE
    set_acct("codex", "default", Some(90.0), Some(90.0), Some(494.0), false);
    let n_cred1 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert_eq!(n_cred1.len(), 1);
    assert_eq!(n_cred1[0].transition, "credits_started");
    assert_eq!(n_cred1[0].severity, "warn");
    assert_eq!(n_cred1[0].peer_id, "codex");
    assert_eq!(n_cred1[0].new_state, "consuming_credits");
    assert_eq!(n_cred1[0].url, "/#budget/codex");

    // Budget view now reports consuming_credits = true and budget_state = "consuming_credits"
    let rep_cred = usage::compute_budget_report(&ws, &conn).unwrap();
    let codex_cred = &rep_cred.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert!(codex_cred.consuming_credits);
    assert_eq!(codex_cred.budget_state, "consuming_credits");

    // Continued credit drop does NOT re-fire while already active
    set_acct("codex", "default", Some(85.0), Some(85.0), Some(489.0), false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());

    // Re-arm credits_started after weekly >= 5% AND credits unchanged for >= 30m
    let thirty_one_mins_ago = (Utc::now() - ChronoDuration::minutes(31))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    conn.execute(
        "UPDATE budget_notice_state SET credits_last_drop_at = ?1 WHERE peer_id = 'codex' AND account_id = 'default'",
        params![thirty_one_mins_ago],
    )
    .unwrap();
    assert!(
        usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty(),
        "re-arming credits_started must be silent"
    );

    // 4. `throttled` (warn): <= 20% with no standby fires once; 19% <-> 21% bounce does NOT re-fire; > 25% re-arms
    set_acct("codex", "default", Some(19.0), Some(50.0), Some(489.0), false);
    let n_thr1 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert_eq!(n_thr1.len(), 1);
    assert_eq!(n_thr1[0].transition, "throttled");
    assert_eq!(n_thr1[0].severity, "warn");
    assert_eq!(n_thr1[0].new_state, "throttled");

    let rep_thr = usage::compute_budget_report(&ws, &conn).unwrap();
    let codex_thr = &rep_thr.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert_eq!(codex_thr.budget_state, "throttled");

    // Bounce 21% -> 19% stays suppressed (hysteresis re-arm threshold is > 25%)
    set_acct("codex", "default", Some(21.0), Some(50.0), Some(489.0), false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
    set_acct("codex", "default", Some(19.0), Some(50.0), Some(489.0), false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());

    // Recover > 25% -> re-arms silently; drop back to 18% -> fires again
    set_acct("codex", "default", Some(28.0), Some(50.0), Some(489.0), false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
    set_acct("codex", "default", Some(18.0), Some(50.0), Some(489.0), false);
    let n_thr2 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert_eq!(n_thr2.len(), 1);
    assert_eq!(n_thr2[0].transition, "throttled");

    // Meanwhile claude/tpurtell at 15% with healthy standby vimoin (90%) must NOT emit throttled
    set_acct("claude", "tpurtell", Some(15.0), Some(50.0), None, false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());

    // 5. `exhausted` (crit) + hysteresis (> 5% re-arm)
    set_acct("codex", "default", Some(0.0), Some(0.0), None, true);
    let n_exh1 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert_eq!(n_exh1.len(), 1);
    assert_eq!(n_exh1[0].transition, "exhausted");
    assert_eq!(n_exh1[0].severity, "crit");
    assert_eq!(n_exh1[0].new_state, "exhausted");

    let rep_exh = usage::compute_budget_report(&ws, &conn).unwrap();
    let codex_exh = &rep_exh.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert_eq!(codex_exh.budget_state, "exhausted");

    // 3% -> 0% does NOT re-fire (below 5% re-arm bar)
    set_acct("codex", "default", Some(3.0), Some(3.0), None, false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
    set_acct("codex", "default", Some(0.0), Some(0.0), None, true);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());

    // 10% -> re-arms silently; 0% -> fires again
    set_acct("codex", "default", Some(10.0), Some(10.0), None, false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
    set_acct("codex", "default", Some(0.0), Some(0.0), None, true);
    let n_exh2 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert_eq!(n_exh2.len(), 1);
    assert_eq!(n_exh2[0].transition, "exhausted");

    // 6. `failover` (info) and `failover_return` (info)
    let sw_out = accounts::AccountSwitchOutcome {
        peer_id: "claude".into(),
        from_account: "tpurtell".into(),
        to_account: "vimoin".into(),
        relaunched: false,
        probed: false,
        reason: "auto_failover: quota_exhausted".into(),
    };
    let n_fo = usage::emit_failover_notice(&ws, &conn, &sw_out)
        .unwrap()
        .expect("failover notice expected");
    assert_eq!(n_fo.transition, "failover");
    assert_eq!(n_fo.severity, "info");
    assert_eq!(n_fo.old_state, "tpurtell");
    assert_eq!(n_fo.new_state, "vimoin");

    let sw_back = accounts::AccountSwitchOutcome {
        peer_id: "claude".into(),
        from_account: "vimoin".into(),
        to_account: "tpurtell".into(),
        relaunched: false,
        probed: false,
        reason: "auto_failover: primary_recovered".into(),
    };
    let n_ret = usage::emit_failover_notice(&ws, &conn, &sw_back)
        .unwrap()
        .expect("failover_return notice expected");
    assert_eq!(n_ret.transition, "failover_return");
    assert_eq!(n_ret.severity, "info");
    assert_eq!(n_ret.old_state, "vimoin");
    assert_eq!(n_ret.new_state, "tpurtell");
    drop(conn);

    // 7. HTTP Snapshot exposes `budget.notices`, `operator_notices`, and POST /api/operator/read marks read
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() { buf[split + 4..].to_vec() } else { Vec::new() };
        (h, b)
    };

    let (snap_h, snap_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"), "{snap_h}");
    let snap_v: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    let caps: Vec<&str> = snap_v["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(caps.contains(&"budget.notices"), "missing budget.notices cap: {caps:?}");
    assert!(caps.contains(&"artifact.link"), "missing artifact.link cap: {caps:?}");

    let notices = snap_v["operator_notices"].as_array().unwrap();
    assert_eq!(notices.len(), 7, "expected 7 notices (1 cred + 2 thr + 2 exh + 1 fo + 1 ret)");
    assert_eq!(notices[0]["transition"], "failover_return", "newest first");
    assert!(notices[0]["read_at"].is_null());
    let newest_id = notices[0]["id"].as_i64().unwrap();

    // Mark single notice read (`scope: "notice"`)
    let one_body = serde_json::json!({"scope": "notice", "notice_id": newest_id}).to_string();
    let (r1_h, r1_b) = http_raw(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        addr.port(),
        addr.port(),
        keys.operator_token,
        one_body.len(),
        one_body
    ));
    assert!(r1_h.starts_with("HTTP/1.1 200 OK"), "{r1_h}");
    let r1_v: serde_json::Value = serde_json::from_slice(&r1_b).unwrap();
    assert_eq!(r1_v["marked"], 1);

    // Mark all remaining notices read (`scope: "notices"`)
    let all_body = serde_json::json!({"scope": "notices", "up_to_id": newest_id}).to_string();
    let (r2_h, r2_b) = http_raw(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{}",
        addr.port(),
        addr.port(),
        keys.operator_token,
        all_body.len(),
        all_body
    ));
    assert!(r2_h.starts_with("HTTP/1.1 200 OK"), "{r2_h}");
    let r2_v: serde_json::Value = serde_json::from_slice(&r2_b).unwrap();
    assert_eq!(r2_v["marked"], 6);

    // Verify all notices now have non-null read_at in /api/snapshot
    let (_, snap2_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    let snap2_v: serde_json::Value = serde_json::from_slice(&snap2_b).unwrap();
    for n in snap2_v["operator_notices"].as_array().unwrap() {
        assert!(n["read_at"].is_string(), "expected read_at set on {n}");
    }

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_link_artifacts_url_validation_snapshot_and_author_summary() {
    use peerswarm::{push, server, summarizer};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let cfg = std::fs::read_to_string(root.join("peerswarm.toml")).unwrap();
    // Enable summarizer pointing to an env var we populate so any accidental LLM enqueue would be caught!
    let with_sum = format!(
        "{cfg}\n[summarizer]\nenabled = true\napi_key_env = \"PEERSWARM_TEST_LINK_SUM_KEY\"\n"
    );
    std::fs::write(root.join("peerswarm.toml"), with_sum).unwrap();
    std::env::set_var("PEERSWARM_TEST_LINK_SUM_KEY", "dummy-local-key-value");

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // 1. Reject unsafe / malformed URLs (fail closed)
    for bad in [
        "javascript:alert(1)",
        "JAVASCRIPT:void(0)",
        "data:text/html,<h1>xss</h1>",
        "ftp://example.com/file",
        "https://claude.ai/artifact/with space",
        "https://",
        "",
    ] {
        assert!(
            artifact::link_artifact(
                &mut conn,
                bad,
                "Bad",
                "Bad summary",
                None,
                None,
                "link",
                None,
                Some("claude"),
            )
            .is_err(),
            "URL '{bad}' must be rejected"
        );
    }

    // 2. Store a valid external link artifact with author summary, bullets, and tags
    let rec = artifact::link_artifact(
        &mut conn,
        "https://claude.ai/artifact/abc123",
        "Interactive KV Cache Visualizer",
        "Visualizes HY4 MLA paged KV layout and SMEM pressure across batch sizes.",
        Some(r#"["Shows 2 MiB donor heap page lifecycle","Compares FP8 vs BF16 KV footprint","Highlights SM120 vs SM121 bandwidth roof"]"#),
        Some("kv-cache, MLA, hy4"),
        "viz",
        None,
        Some("claude"),
    )
    .unwrap();
    let expected_rel = format!("link:{}", rec.id);
    assert_eq!(rec.rel_path, expected_rel);
    assert_eq!(rec.path.as_deref(), Some(expected_rel.as_str()));
    assert_eq!(rec.size_bytes, 0);
    assert_eq!(rec.url.as_deref(), Some("https://claude.ai/artifact/abc123"));
    assert_eq!(rec.title.as_deref(), Some("Interactive KV Cache Visualizer"));
    assert_eq!(rec.bullets.as_ref().unwrap().len(), 3);
    assert_eq!(
        rec.tags.as_ref().unwrap(),
        &vec!["kv-cache".to_string(), "mla".to_string(), "hy4".to_string()]
    );

    // Confirm event logged
    let ev_cnt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE kind = 'artifact.link'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ev_cnt, 1);

    // 3. Even if a stray summary_requests row existed for link:<id>, collector skips & cleans it without LLM job
    summarizer::enqueue_summary_request(&conn, "artifact", &expected_rel).unwrap();
    let existing = summarizer::load_summary_map(&conn).unwrap();
    assert!(
        existing
            .get("artifact")
            .and_then(|m| m.get(&expected_rel))
            .is_some(),
        "load_summary_map must surface author summary for link artifact"
    );
    let pending = summarizer::collect_all_pending_jobs(&ws, &conn, &existing, false).unwrap();
    assert!(
        !pending
            .iter()
            .any(|j| j.entity_type == "artifact" && j.entity_id == expected_rel),
        "link artifact must NEVER produce an LLM summarizer job"
    );
    let req_cnt_after_collect: i64 = conn
        .query_row("SELECT COUNT(*) FROM summary_requests", [], |r| r.get(0))
        .unwrap();
    assert_eq!(req_cnt_after_collect, 0);
    drop(conn);

    // 4. Verify HTTP /api/snapshot and GET /api/summary?kind=artifact&id=link:<id>
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() { buf[split + 4..].to_vec() } else { Vec::new() };
        (h, b)
    };

    let (snap_h, snap_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"), "{snap_h}");
    let snap_v: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    let arts = snap_v["artifacts"].as_array().unwrap();
    let a0 = arts
        .iter()
        .find(|a| a["rel_path"] == expected_rel.as_str())
        .expect("link artifact must appear in snapshot.artifacts[]");
    assert_eq!(a0["path"], expected_rel);
    assert_eq!(a0["url"], "https://claude.ai/artifact/abc123");
    assert_eq!(a0["title"], "Interactive KV Cache Visualizer");
    assert_eq!(
        a0["author_summary"],
        "Visualizes HY4 MLA paged KV layout and SMEM pressure across batch sizes."
    );
    assert_eq!(a0["bullets"].as_array().unwrap().len(), 3);
    assert_eq!(a0["tags"].as_array().unwrap().len(), 3);

    // Also surfaced directly under snapshot.summaries.artifact["link:<id>"]
    let snap_sum = &snap_v["summaries"]["artifact"][&expected_rel];
    assert_eq!(snap_sum["source"], "author");
    assert_eq!(snap_sum["model"], "author");
    assert_eq!(snap_sum["short_title"], "Interactive KV Cache Visualizer");

    // GET /api/summary?kind=artifact&id=link:<id> returns 200 immediately with source="author"
    let (sum_h, sum_b) = http_raw(&format!(
        "GET /api/summary?kind=artifact&id={expected_rel} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    assert!(sum_h.starts_with("HTTP/1.1 200 OK"), "{sum_h}");
    let sum_v: serde_json::Value = serde_json::from_slice(&sum_b).unwrap();
    assert_eq!(sum_v["kind"], "artifact");
    assert_eq!(sum_v["id"], expected_rel);
    assert_eq!(sum_v["source"], "author");
    assert_eq!(sum_v["model"], "author");
    assert_eq!(sum_v["short_title"], "Interactive KV Cache Visualizer");
    assert_eq!(
        sum_v["summary"],
        "Visualizes HY4 MLA paged KV layout and SMEM pressure across batch sizes."
    );
    assert_eq!(sum_v["bullets"].as_array().unwrap().len(), 3);
    assert_eq!(sum_v["tags"].as_array().unwrap().len(), 3);
    assert_eq!(sum_v["stale"], false);

    // Confirm ZERO summary_requests rows were enqueued
    {
        let conn = open_workspace_db(&ws).unwrap();
        let req_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM summary_requests", [], |r| r.get(0))
            .unwrap();
        assert_eq!(req_cnt, 0, "GET /api/summary on link artifact must NEVER enqueue summary_requests");
    }

    // 5. [Review #43 N3] Author-provided link artifact fields are redacted before serving
    let fake_tok = format!("{}{}", ["gh", "p_"].concat(), "ABCDEF1234567890abcdef1234567890abcd");
    let red_rel = {
        let mut conn = open_workspace_db(&ws).unwrap();
        let r = artifact::link_artifact(
            &mut conn,
            "https://claude.ai/artifact/secret-check",
            &format!("Report with {fake_tok}"),
            &format!("Summary leaking {fake_tok} here"),
            Some(&serde_json::json!([format!("Bullet leaking {fake_tok}")]).to_string()),
            Some("security"),
            "link",
            None,
            Some("claude"),
        )
        .unwrap();
        r.rel_path
    };
    let (_, snap_r_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    let snap_r_str = String::from_utf8_lossy(&snap_r_b);
    assert!(
        !snap_r_str.contains(&fake_tok),
        "N3: raw secret in link artifact must NEVER appear in /api/snapshot"
    );
    let (_, sum_r_b) = http_raw(&format!(
        "GET /api/summary?kind=artifact&id={red_rel} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    let sum_r_str = String::from_utf8_lossy(&sum_r_b);
    assert!(
        !sum_r_str.contains(&fake_tok),
        "N3: raw secret in link artifact must NEVER appear in /api/summary"
    );
    assert!(sum_r_str.contains("[REDACTED:"), "expected redaction marker in /api/summary: {sum_r_str}");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
    std::env::remove_var("PEERSWARM_TEST_LINK_SUM_KEY");
}

#[test]
fn test_budget_notices_credits_drain_to_zero_fires_exhausted() {
    use chrono::{Duration as ChronoDuration, Utc};
    use peerswarm::usage;
    use rusqlite::params;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let future_reset = (Utc::now() + ChronoDuration::days(3))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let set_codex = |weekly: f64, five_h: f64, credits: f64, exhausted: bool| {
        conn.execute(
            "UPDATE accounts
             SET weekly_remaining_pct = ?1,
                 five_hour_remaining_pct = ?2,
                 credits_balance = ?3,
                 exhausted = ?4,
                 weekly_resets_at = ?5,
                 last_checked_at = ?6
             WHERE peer_id = 'codex' AND account_id = 'default'",
            params![
                weekly,
                five_h,
                credits,
                if exhausted { 1 } else { 0 },
                future_reset,
                peerswarm::models::now_iso(),
            ],
        )
        .unwrap();
    };

    // 1. Baseline healthy (20% weekly, 100.0 paid credits) -> 0 notices
    set_codex(20.0, 50.0, 100.0, false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
    let rep1 = usage::compute_budget_report(&ws, &conn).unwrap();
    let acc1 = &rep1.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert!(!acc1.consuming_credits);
    assert_ne!(acc1.budget_state, "consuming_credits");
    assert_ne!(acc1.budget_state, "exhausted");

    // 2. Weekly hits 0% while paid credits are still positive (100.0) -> consuming_credits + credits_started
    set_codex(0.0, 50.0, 100.0, false);
    let n2 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    assert!(
        n2.iter().any(|n| n.transition == "credits_started" && n.severity == "warn"),
        "expected credits_started when weekly hits 0% with positive credits, got: {n2:?}"
    );
    assert!(
        !n2.iter().any(|n| n.transition == "exhausted"),
        "must NOT emit exhausted while paid credits remain positive"
    );
    let rep2 = usage::compute_budget_report(&ws, &conn).unwrap();
    let acc2 = &rep2.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert!(acc2.consuming_credits);
    assert_eq!(acc2.budget_state, "consuming_credits");

    // 3. Credits continue dropping (100.0 -> 25.0) -> still consuming_credits, 0 new notices
    set_codex(0.0, 50.0, 25.0, false);
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
    let rep3 = usage::compute_budget_report(&ws, &conn).unwrap();
    let acc3 = &rep3.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert!(acc3.consuming_credits);
    assert_eq!(acc3.budget_state, "consuming_credits");

    // 4. Paid credits drain to 0.0 while weekly is still 0% -> MUST exit consuming_credits,
    //    report budget_state == "exhausted", AND fire critical `exhausted` notice (Review #43 I2)!
    set_codex(0.0, 0.0, 0.0, false);
    let n4 = usage::evaluate_budget_notices(&ws, &conn).unwrap();
    let exh = n4
        .iter()
        .find(|n| n.transition == "exhausted")
        .expect("Review #43 I2: draining credits to 0 at 0% weekly MUST fire exhausted notice");
    assert_eq!(exh.severity, "crit");
    assert_eq!(exh.old_state, "consuming_credits");
    assert_eq!(exh.new_state, "exhausted");

    let rep4 = usage::compute_budget_report(&ws, &conn).unwrap();
    let acc4 = &rep4.peers.iter().find(|p| p.peer_id == "codex").unwrap().accounts[0];
    assert!(!acc4.consuming_credits, "consuming_credits must be false at 0 credits");
    assert_eq!(acc4.budget_state, "exhausted");

    // 5. Subsequent poll at 0% / 0 credits does NOT duplicate the exhausted notice
    assert!(usage::evaluate_budget_notices(&ws, &conn).unwrap().is_empty());
}

fn setup_worker_capable_repo_with_host(
    coordinator_host: Option<&str>,
    worker_host: &str,
) -> (TempDir, PathBuf) {
    tmux::enable_process_test_tmux_isolation();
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
        .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
        .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
        .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
        .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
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
    let mock_home = mock_root.join("mock_home");
    std::fs::create_dir_all(&mock_home).unwrap();
    let ssh_path = mock_bin.join("ssh");
    let ssh_script = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
LOG_DIR={log_dir}
MOCK_BIN={mock_bin}
MOCK_HOME={mock_home}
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
# NIT 11: Isolate HOME when pointing at a real user home so `bash -lc` never loads
# `~/.profile` and prepends a host-installed `peerswarm` ahead of `$MOCK_BIN`.
case "${{HOME:-}}" in
    /tmp/*|"$LOG_DIR"*) ;;
    *) export HOME="$MOCK_HOME" ;;
esac
export PATH="$MOCK_BIN:/usr/bin:/bin"
if [ "$NO_STDIN" = "1" ]; then
    exec bash -c "$REMOTE_CMD" </dev/null
else
    exec bash -c "$REMOTE_CMD"
fi
"#,
        log_dir = tmux::shell_quote(&mock_root.display().to_string()),
        mock_bin = tmux::shell_quote(&mock_bin.display().to_string()),
        mock_home = tmux::shell_quote(&mock_home.display().to_string()),
    );
    std::fs::write(&ssh_path, ssh_script).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for p in [&sr_path, &sc_path, &ssh_path] {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        // Expose the compiled `peerswarm` binary in MOCK_BIN so real-exec mock SSH executes
        // `peerswarm worker-compat` for both coordinator pre-checks and worker-side startup checks.
        let ps_link = mock_bin.join("peerswarm");
        let _ = std::fs::remove_file(&ps_link);
        std::os::unix::fs::symlink(bin_path(), &ps_link).unwrap();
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
            .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
            .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
            .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
            .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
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
            "--name",
            "custom_inner_sub",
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
            "--name",
            "custom_outer_sub",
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
    // Verify BOTH top-level and nested submodules restored their `.gitmodules` origin URLs
    // (NOT the local `.git/peerswarm-submodules/...` transfer store!), even with custom names != paths!
    let expected_outer_url_v2 = outer_upstream.to_str().unwrap();
    let expected_inner_url_v2 = inner_upstream.to_str().unwrap();
    assert_eq!(
        run_git(&wt1.join("third_party/outer"), &["remote", "get-url", "origin"]),
        expected_outer_url_v2,
        "gen 1 top-level submodule origin must match .gitmodules URL"
    );
    assert_eq!(
        run_git(
            &wt1.join("third_party/outer/deps/inner"),
            &["remote", "get-url", "origin"]
        ),
        expected_inner_url_v2,
        "gen 1 nested submodule origin must match .gitmodules URL"
    );
    assert!(run_git(&wt1, &["status", "--short"]).is_empty());
    assert!(!remote_state.join("work/peerswarm.db").exists());

    // 6. B2: Commit v3 at both levels (updating .gitmodules to realistic HTTPS upstream URLs!)
    //    and submit job #2 with the EXACT SAME `--sync-slug sync-demo`!
    //    Job #2 MUST materialize an immutable new generation `j<id2>` WITHOUT clobbering `j<id1>`,
    //    and restore the exact HTTPS `.gitmodules` origin URLs offline without touching the network!
    let expected_outer_url_v3 = "https://github.com/tpurtell/sparkinfer-glmrt.git";
    let expected_inner_url_v3 = "https://github.com/example/nested-inner.git";
    std::fs::write(local_inner.join("leaf.h"), "#define LEAF_VER 300\n").unwrap();
    run_git(&local_inner, &["add", "."]);
    run_git(&local_inner, &["commit", "-m", "inner v3"]);
    let expected_inner_v3 = run_git(&local_inner, &["rev-parse", "HEAD"]);

    run_git(
        &local_outer,
        &[
            "config",
            "-f",
            ".gitmodules",
            "submodule.custom_inner_sub.url",
            expected_inner_url_v3,
        ],
    );
    std::fs::write(local_outer.join("kernel.cu"), "// outer v3\n").unwrap();
    run_git(&local_outer, &["add", ".gitmodules", "kernel.cu", "deps/inner"]);
    run_git(&local_outer, &["commit", "-m", "outer v3"]);
    let expected_outer_v3 = run_git(&local_outer, &["rev-parse", "HEAD"]);

    run_git(
        &local_repo,
        &[
            "config",
            "-f",
            ".gitmodules",
            "submodule.custom_outer_sub.url",
            expected_outer_url_v3,
        ],
    );
    std::fs::write(local_repo.join("app.txt"), "super-v3\n").unwrap();
    run_git(&local_repo, &["add", ".gitmodules", "app.txt", "third_party/outer"]);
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

    // Verify generation 2 has v3 + restored HTTPS .gitmodules origin URLs, AND generation 1
    // STILL has v2 HEADs + v2 origin URLs untouched!
    assert_eq!(run_git(&wt2, &["rev-parse", "HEAD"]), expected_super_v3);
    assert_eq!(run_git(&wt2.join("third_party/outer"), &["rev-parse", "HEAD"]), expected_outer_v3);
    assert_eq!(
        run_git(&wt2.join("third_party/outer/deps/inner"), &["rev-parse", "HEAD"]),
        expected_inner_v3
    );
    assert_eq!(
        run_git(&wt2.join("third_party/outer"), &["remote", "get-url", "origin"]),
        expected_outer_url_v3,
        "gen 2 top-level submodule origin must match v3 HTTPS .gitmodules URL"
    );
    assert_eq!(
        run_git(
            &wt2.join("third_party/outer/deps/inner"),
            &["remote", "get-url", "origin"]
        ),
        expected_inner_url_v3,
        "gen 2 nested submodule origin must match v3 HTTPS .gitmodules URL"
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
    assert_eq!(
        run_git(&wt1.join("third_party/outer"), &["remote", "get-url", "origin"]),
        expected_outer_url_v2
    );
    assert_eq!(
        run_git(
            &wt1.join("third_party/outer/deps/inner"),
            &["remote", "get-url", "origin"]
        ),
        expected_inner_url_v2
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
        let out = Command::new("git")
            .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
            .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
            .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
            .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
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

#[test]
fn test_lease_holder_attribution_and_peer_health_evidence_dismissal() {
    use peerswarm::{push, resource, server};
    use rusqlite::params;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    // 1. Verify classify_screen_with_evidence extracts exact diagnostic line on errors & clears on idle/busy
    let (st_rl, _, ev_rl) = tmux::classify_screen_with_evidence(
        "claude",
        "Working on patch...\nError: HTTP 429 Too Many Requests (retry in 30s)\n",
    );
    assert_eq!(st_rl, "rate_limited");
    assert_eq!(
        ev_rl.as_deref(),
        Some("Error: HTTP 429 Too Many Requests (retry in 30s)")
    );
    let (st_q, _, ev_q) = tmux::classify_screen_with_evidence(
        "codex",
        "You have reached your weekly limit for this plan.\n",
    );
    assert_eq!(st_q, "quota_exhausted");
    assert_eq!(
        ev_q.as_deref(),
        Some("You have reached your weekly limit for this plan.")
    );
    let (st_idle, _, ev_idle) = tmux::classify_screen_with_evidence("agy", "All good\n>\n");
    assert_eq!(st_idle, "idle");
    assert!(ev_idle.is_none());

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // Seed an item + durable job so §9.4 lease.holder can attribute to it
    let item = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "KV keys gate",
            body: "Verify KV keys",
            kind: "task",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("claude"),
            created_by: "agy",
            branch: Some("work/claude/kv-keys-u0"),
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    let now = peerswarm::models::now_iso();
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, notify_master, started_at)
         VALUES ('kv-keys-u0-gate-full3', 'peerswarm-job-kv-keys.service', 'local', 'claude', ?1, '/tmp', '[\"gpu0\"]', 'echo gate', '/tmp/a.log', '/tmp/a.exit', 'running', 1, ?2)",
        params![item.id, now],
    )
    .unwrap();
    let job_id = conn.last_insert_rowid();

    // Acquire a gpu0 lease with PEERSWARM_JOB_ID + explicit task/branch/sha metadata (§9.4)
    std::env::set_var("PEERSWARM_JOB_ID", job_id.to_string());
    let meta = resource::TicketMeta {
        task: Some("kv-keys-u0"),
        branch: Some("work/claude/kv-keys-u0"),
        sha: Some("61e3ce3f5b"),
    };
    let grant_job = resource::acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["gpu0".to_string()],
        false,
        false,
        5,
        Some(300),
        false,
        10,
        "claude",
        "scripts/gate.sh",
        &meta,
    )
    .unwrap()
    .unwrap();
    std::env::remove_var("PEERSWARM_JOB_ID");

    // Also seed an adhoc gpu1 held ticket (simulating another process) to check `kind: "adhoc"`
    let my_pid = std::process::id() as i64;
    let my_ticks = peerswarm::proc_util::read_proc_stat(my_pid)
        .map(|s| s.start_ticks)
        .unwrap_or(0);
    conn.execute(
        "INSERT INTO resource_tickets (
            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
            owner, command, max_run_secs, stop_grace_secs, task, created_at, granted_at
         ) VALUES ('[\"gpu1\"]', 0, 0, 'held', ?1, ?2, 'codex', 'python3 bench.py', 300, 10, 'bench-sweep', ?3, ?3)",
        params![my_pid, my_ticks, now],
    )
    .unwrap();
    let adhoc_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu1', 0)",
        params![adhoc_seq],
    )
    .unwrap();

    // Seed claude peer with rate_limited + status_evidence for Ask #16
    let ev1 = "Error: HTTP 429 Too Many Requests from upstream";
    conn.execute(
        "UPDATE peers SET status = 'rate_limited', status_evidence = ?1, breaker_state = 'open', breaker_reason = 'test breaker' WHERE id = 'claude'",
        params![ev1],
    )
    .unwrap();
    drop(conn);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() { buf[split + 4..].to_vec() } else { Vec::new() };
        (h, b)
    };

    let (snap_h, snap_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"), "{snap_h}");
    let snap_v: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    let caps: Vec<&str> = snap_v["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(caps.contains(&"lease.holder"), "missing lease.holder cap: {caps:?}");
    assert!(
        caps.contains(&"peer.health_dismiss"),
        "missing peer.health_dismiss cap: {caps:?}"
    );

    // Verify gpu0 holder attribution (§9.4)
    let res_arr = snap_v["resources"]["resources"].as_array().unwrap();
    let gpu0 = res_arr.iter().find(|r| r["name"] == "gpu0").unwrap();
    let h0 = &gpu0["holders"][0]["holder"];
    assert_eq!(h0["kind"], "job");
    assert_eq!(h0["job_id"], job_id);
    assert_eq!(h0["job_name"], "kv-keys-u0-gate-full3");
    assert_eq!(h0["item_id"], item.id);
    assert_eq!(h0["peer"], "claude");
    assert_eq!(h0["task"], "kv-keys-u0");
    assert_eq!(h0["branch"], "work/claude/kv-keys-u0");
    assert_eq!(h0["sha"], "61e3ce3f5b");
    assert_eq!(h0["source"], "recorded");

    // Verify gpu1 adhoc holder attribution
    let gpu1 = res_arr.iter().find(|r| r["name"] == "gpu1").unwrap();
    let h1 = &gpu1["holders"][0]["holder"];
    assert_eq!(h1["kind"], "adhoc");
    assert!(h1["job_id"].is_null());
    assert_eq!(h1["peer"], "codex");
    assert_eq!(h1["task"], "bench-sweep");
    assert_eq!(h1["source"], "recorded");

    // Verify Ask #16 status_evidence & scoped peer_health dismissal
    let claude_p = snap_v["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "claude")
        .unwrap();
    assert_eq!(claude_p["status"], "rate_limited");
    assert_eq!(claude_p["status_evidence"], ev1);
    assert_eq!(claude_p["status_dismissed"], false);
    let hash1 = claude_p["status_evidence_hash"].as_str().unwrap().to_string();
    assert_eq!(hash1.len(), 64);

    // Dismiss strictly for (claude, rate_limited, hash1) with explicit undo: false
    let dis_body = serde_json::json!({
        "scope": "peer_health",
        "peer": "claude",
        "status": "rate_limited",
        "evidence_hash": hash1,
        "undo": false,
    })
    .to_string();
    let (d_h, d_b) = http_raw(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{dis_body}",
        addr.port(),
        addr.port(),
        keys.operator_token,
        dis_body.len()
    ));
    assert!(d_h.starts_with("HTTP/1.1 200 OK"), "{d_h}");
    let d_v: serde_json::Value = serde_json::from_slice(&d_b).unwrap();
    assert_eq!(d_v["undo"], false);

    // Snapshot now shows status_dismissed == true while status & breaker_state stay truthful!
    let (_, snap2_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    let snap2_v: serde_json::Value = serde_json::from_slice(&snap2_b).unwrap();
    let claude_p2 = snap2_v["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "claude")
        .unwrap();
    assert_eq!(claude_p2["status"], "rate_limited");
    assert_eq!(claude_p2["breaker_state"], "open");
    assert_eq!(claude_p2["status_dismissed"], true);

    // Undo dismissal (undo: true) MUST clear status_dismissed_* columns and re-surface the alert!
    let undo_body = serde_json::json!({
        "scope": "peer_health",
        "peer": "claude",
        "undo": true,
    })
    .to_string();
    let (u_h, u_b) = http_raw(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{undo_body}",
        addr.port(),
        addr.port(),
        keys.operator_token,
        undo_body.len()
    ));
    assert!(u_h.starts_with("HTTP/1.1 200 OK"), "{u_h}");
    let u_v: serde_json::Value = serde_json::from_slice(&u_b).unwrap();
    assert_eq!(u_v["ok"], true);
    assert_eq!(u_v["undo"], true);
    {
        let conn = open_workspace_db(&ws).unwrap();
        let rec = peerswarm::tmux::get_peer_record(&conn, "claude").unwrap();
        assert_eq!(rec.status_dismissed_status, None);
        assert_eq!(rec.status_dismissed_hash, None);
        assert_eq!(rec.status_dismissed_at, None);
    }
    let (_, snap_undo_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    let snap_undo_v: serde_json::Value = serde_json::from_slice(&snap_undo_b).unwrap();
    let claude_undo = snap_undo_v["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "claude")
        .unwrap();
    assert_eq!(claude_undo["status"], "rate_limited");
    assert_eq!(claude_undo["breaker_state"], "open");
    assert_eq!(claude_undo["status_dismissed"], false);

    // Non-boolean undo must be rejected with 400
    let bad_undo = serde_json::json!({
        "scope": "peer_health",
        "peer": "claude",
        "undo": "yes",
    })
    .to_string();
    let (bu_h, _) = http_raw(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{bad_undo}",
        addr.port(),
        addr.port(),
        keys.operator_token,
        bad_undo.len()
    ));
    assert!(bu_h.starts_with("HTTP/1.1 400 Bad Request"), "{bu_h}");

    // Re-dismiss before checking new-error resurfacing
    let (d2_h, _) = http_raw(&format!(
        "POST /api/operator/read HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n{dis_body}",
        addr.port(),
        addr.port(),
        keys.operator_token,
        dis_body.len()
    ));
    assert!(d2_h.starts_with("HTTP/1.1 200 OK"), "{d2_h}");

    // A NEW/different error line MUST resurface immediately (status_dismissed == false)!
    {
        let conn = open_workspace_db(&ws).unwrap();
        conn.execute(
            "UPDATE peers SET status_evidence = 'Error: HTTP 503 Service Unavailable' WHERE id = 'claude'",
            [],
        )
        .unwrap();
    }
    let (_, snap3_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    let snap3_v: serde_json::Value = serde_json::from_slice(&snap3_b).unwrap();
    let claude_p3 = snap3_v["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "claude")
        .unwrap();
    assert_eq!(claude_p3["status_dismissed"], false);
    assert_ne!(claude_p3["status_evidence_hash"], hash1);

    // Clean up held tickets
    {
        let mut conn = open_workspace_db(&ws).unwrap();
        let _ = resource::release_ticket(&mut conn, grant_job.ticket_seq);
        let _ = resource::release_ticket(&mut conn, adhoc_seq);
    }

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_review56_remote_holder_validation_and_dismissal_clear_on_recovery() {
    use peerswarm::{resource, tmux};
    use rusqlite::params;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let now = chrono::Utc::now().to_rfc3339();
    let my_pid = std::process::id() as i64;
    let my_ticks = peerswarm::proc_util::read_proc_stat(my_pid)
        .map(|s| s.start_ticks)
        .unwrap_or(0);

    // --- [N2] Fabricated PEERSWARM_JOB_ID=999999 must be rejected at acquire AND resolve_holder ---
    // Acquire first (before seeding synthetic same-PID tickets) so nesting guard stays happy.
    std::env::set_var("PEERSWARM_JOB_ID", "999999");
    let grant_bogus = resource::acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["build".to_string()],
        false,
        false,
        5,
        Some(60),
        false,
        10,
        "codex",
        "cargo check",
        &resource::TicketMeta::default(),
    )
    .unwrap()
    .unwrap();
    std::env::remove_var("PEERSWARM_JOB_ID");
    let stored_jid: Option<i64> = conn
        .query_row(
            "SELECT job_id FROM resource_tickets WHERE seq = ?1",
            params![grant_bogus.ticket_seq],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored_jid, None, "N2: non-existent PEERSWARM_JOB_ID must not be persisted");

    // Even if a bogus job_id was injected directly in DB, resolve_holder must NOT attribute kind="job"
    conn.execute(
        "UPDATE resource_tickets SET job_id = 999999 WHERE seq = ?1",
        params![grant_bogus.ticket_seq],
    )
    .unwrap();

    // --- [I1] Queued/staging remote jobs must NEVER be credited for a held ad-hoc lease ---
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, command, workdir, log_path, exit_file, status, started_at)
         VALUES ('waiting-remote', 'peerswarm-job-waiting', 'maxq', 'claude', 'echo wait', '/tmp', '/tmp/w.log', '/tmp/w.exit', 'queued', ?1)",
        params![now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, command, workdir, log_path, exit_file, status, started_at)
         VALUES ('staging-remote', 'peerswarm-job-staging', 'maxq', 'claude', 'echo stage', '/tmp', '/tmp/s.log', '/tmp/s.exit', 'staging', ?1)",
        params![now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (
            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
            owner, command, max_run_secs, stop_grace_secs, created_at, granted_at
         ) VALUES ('[\"maxq\"]', 0, 0, 'held', ?1, ?2, 'codex', 'rsync -az model/', 300, 10, ?3, ?3)",
        params![my_pid, my_ticks, now],
    )
    .unwrap();
    let maxq_adhoc_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'maxq', 0)",
        params![maxq_adhoc_seq],
    )
    .unwrap();

    // --- [I1] A truly running remote job (with ticket_seq IS NULL) matches held ticket as source="inferred",
    //          and NEVER matches a queued ticket! ---
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, command, workdir, log_path, exit_file, status, started_at)
         VALUES ('running-rhea', 'peerswarm-job-rhea', 'rhea', 'claude', 'echo run', '/tmp', '/tmp/r.log', '/tmp/r.exit', 'running', ?1)",
        params![now],
    )
    .unwrap();
    let rhea_job_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_tickets (
            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
            owner, command, max_run_secs, stop_grace_secs, created_at, granted_at
         ) VALUES ('[\"rhea\"]', 0, 0, 'held', ?1, ?2, 'claude', 'ssh rhea run', 300, 10, ?3, ?3)",
        params![my_pid, my_ticks, now],
    )
    .unwrap();
    let rhea_held_seq = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'rhea', 0)",
        params![rhea_held_seq],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (
            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
            owner, command, max_run_secs, stop_grace_secs, created_at
         ) VALUES ('[\"rhea\"]', 0, 0, 'queued', ?1, ?2, 'codex', 'ssh rhea queued', 300, 10, ?3)",
        params![my_pid, my_ticks, now],
    )
    .unwrap();
    let rhea_queued_seq = conn.last_insert_rowid();

    let status_report = resource::resource_status(&ws, &mut conn).unwrap();

    // Check maxq: ad-hoc lease is NOT credited to queued/staging remote jobs
    let maxq_entry = status_report
        .resources
        .iter()
        .find(|r| r.name == "maxq")
        .unwrap();
    assert_eq!(maxq_entry.holders.len(), 1);
    let maxq_h = &maxq_entry.holders[0].holder;
    assert_eq!(maxq_h.kind, "adhoc");
    assert_eq!(maxq_h.job_id, None);
    assert_eq!(maxq_h.job_name, None);
    assert_eq!(maxq_h.source, "none");

    // Check rhea: held ticket gets source="inferred"; queued ticket does NOT match running job
    let rhea_entry = status_report
        .resources
        .iter()
        .find(|r| r.name == "rhea")
        .unwrap();
    assert_eq!(rhea_entry.holders.len(), 1);
    assert_eq!(rhea_entry.holders[0].holder.kind, "job");
    assert_eq!(rhea_entry.holders[0].holder.job_id, Some(rhea_job_id));
    assert_eq!(rhea_entry.holders[0].holder.source, "inferred");
    assert_eq!(rhea_entry.queued.len(), 1);
    assert_eq!(rhea_entry.queued[0].holder.kind, "adhoc");
    assert_eq!(rhea_entry.queued[0].holder.job_id, None);
    assert_eq!(rhea_entry.queued[0].holder.source, "none");

    // Check build: injected bogus job_id=999999 does NOT spoof kind="job"
    let build_entry = status_report
        .resources
        .iter()
        .find(|r| r.name == "build")
        .unwrap();
    let bogus_h = build_entry
        .holders
        .iter()
        .find(|h| h.seq == grant_bogus.ticket_seq)
        .unwrap();
    assert_eq!(bogus_h.holder.kind, "adhoc");
    assert_eq!(bogus_h.holder.job_id, None);

    // Cleanup tickets
    let _ = resource::release_ticket(&mut conn, grant_bogus.ticket_seq);
    let _ = resource::release_ticket(&mut conn, maxq_adhoc_seq);
    let _ = resource::release_ticket(&mut conn, rhea_held_seq);
    let _ = resource::release_ticket(&mut conn, rhea_queued_seq);

    // --- [N3] Peer health dismissal clears on recovery/status change so a later recurrence surfaces ---
    let ev_same = "Error: weekly quota limit reached";
    let ev_hash = tmux::compute_status_evidence_hash(Some(ev_same)).unwrap();
    conn.execute(
        "UPDATE peers SET status = 'rate_limited', status_evidence = ?1, waiter_pid = ?2, waiter_start_ticks = ?3 WHERE id = 'claude'",
        params![ev_same, my_pid, my_ticks],
    )
    .unwrap();
    tmux::dismiss_peer_health(&conn, "claude", "rate_limited", &ev_hash).unwrap();
    let rec_before = tmux::get_peer_record(&conn, "claude").unwrap();
    assert_eq!(rec_before.status_dismissed_status.as_deref(), Some("rate_limited"));

    // Probe transitions claude (with live waiter_pid and no tmux pane) to status="waiting" -> clears dismissal!
    let _tmux_guard = tmux::ScopedTestTmuxSocket::new().unwrap();
    let health = tmux::probe_peer_health(&ws, &conn, "claude").unwrap();
    assert_eq!(health.status, "waiting");
    assert!(!health.status_dismissed);
    let rec_after = tmux::get_peer_record(&conn, "claude").unwrap();
    assert_eq!(rec_after.status_dismissed_status, None);
    assert_eq!(rec_after.status_dismissed_hash, None);
    assert_eq!(rec_after.status_dismissed_at, None);

    // If the exact same error line recurs later, it MUST surface (status_dismissed == false)
    assert!(!tmux::is_peer_status_dismissed(
        "rate_limited",
        Some(&ev_hash),
        rec_after.status_dismissed_status.as_deref(),
        rec_after.status_dismissed_hash.as_deref(),
    ));
}

#[test]
fn test_job_retry_chain_explicit_link_inference_and_snapshot_api() {
    use peerswarm::{jobs, push, server};
    use rusqlite::params;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // 1. Validate --retries rejects unknown predecessor job ID
    let bad_retry = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            lane: None,
            colab: None,
            name: "bad-retry".into(),
            peer_id: Some("claude".into()),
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
            retried_from_job_id: Some(99999),
            command: vec!["true".into()],
        },
    )
    .unwrap_err();
    assert!(
        bad_retry.to_string().contains("not found"),
        "unexpected error: {bad_retry:#}"
    );

    // 2. Real durable job fails, then explicit --retries launches retry job & succeeds
    let j_fail = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            lane: None,
            colab: None,
            name: "explicit-orig".into(),
            peer_id: Some("claude".into()),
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
            retried_from_job_id: None,
            command: vec!["bash".into(), "-lc".into(), "exit 1".into()],
        },
    )
    .unwrap();
    let (j_fail_done, _) = jobs::wait_job(&ws, &conn, &j_fail.id.to_string(), 15).unwrap();
    assert_eq!(j_fail_done.status, "failed");

    let j_exp_retry = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            lane: None,
            colab: None,
            name: "completely-different-retry-name".into(),
            peer_id: Some("claude".into()),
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
            retried_from_job_id: Some(j_fail.id),
            command: vec!["bash".into(), "-lc".into(), "echo RETRIED_OK".into()],
        },
    )
    .unwrap();
    let (j_exp_done, _) = jobs::wait_job(&ws, &conn, &j_exp_retry.id.to_string(), 15).unwrap();
    assert_eq!(j_exp_done.status, "succeeded");
    assert_eq!(j_exp_done.retried_from_job_id, Some(j_fail.id));

    // 3. Seed multi-hop inferred chain + explicit `link_retry_job` + negative cases
    let insert_job = |name: &str,
                      peer: &str,
                      workdir: &str,
                      status: &str,
                      started_at: &str,
                      finished_at: Option<&str>|
     -> i64 {
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, command, workdir, log_path, exit_file, status, started_at, finished_at)
             VALUES (?1, ?2, 'local', ?3, 'echo test', ?4, '/tmp/j.log', '/tmp/j.exit', ?5, ?6, ?7)",
            params![
                name,
                format!("u-{name}-{started_at}"),
                peer,
                workdir,
                status,
                started_at,
                finished_at
            ],
        )
        .unwrap();
        conn.last_insert_rowid()
    };

    // Multi-hop inferred chain: k3-sm120-row-curves -> -r2 (failed) -> -r2 (succeeded)
    let j_inf1 = insert_job(
        "k3-sm120-row-curves",
        "claude",
        "/wt/k3",
        "failed",
        "2026-11-30T01:00:00Z",
        Some("2026-11-30T01:05:00Z"),
    );
    let j_inf2 = insert_job(
        "k3-sm120-row-curves-r2",
        "claude",
        "/wt/k3",
        "failed",
        "2026-11-30T01:10:00Z",
        Some("2026-11-30T01:15:00Z"),
    );
    let j_inf3 = insert_job(
        "k3-sm120-row-curves-r2",
        "claude",
        "/wt/k3",
        "succeeded",
        "2026-11-30T01:20:00Z",
        Some("2026-11-30T01:25:00Z"),
    );

    // Explicit `peerswarm job link` between differently named jobs + rejection checks
    let j_man_a = insert_job(
        "manual-a",
        "codex",
        "/wt/man",
        "stopped",
        "2026-11-30T02:00:00Z",
        Some("2026-11-30T02:02:00Z"),
    );
    let j_man_b = insert_job(
        "manual-b-fix",
        "codex",
        "/wt/man",
        "failed",
        "2026-11-30T02:05:00Z",
        Some("2026-11-30T02:08:00Z"),
    );
    // Reject self-link, backwards link, and missing job
    assert!(jobs::link_retry_job(&conn, j_man_a, j_man_a).is_err());
    assert!(jobs::link_retry_job(&conn, j_man_b, j_man_a).is_err());
    assert!(jobs::link_retry_job(&conn, j_man_a, 888888).is_err());
    // Valid explicit forward link succeeds
    jobs::link_retry_job(&conn, j_man_a, j_man_b).unwrap();

    // Negative non-link cases: distinct steps, different host suffix, different workdir, overlap
    let j_step1 = insert_job(
        "suite-p2-step1",
        "claude",
        "/wt/suite",
        "failed",
        "2026-11-30T03:00:00Z",
        Some("2026-11-30T03:05:00Z"),
    );
    let _j_step2 = insert_job(
        "suite-p2-step2",
        "claude",
        "/wt/suite",
        "succeeded",
        "2026-11-30T03:06:00Z",
        Some("2026-11-30T03:10:00Z"),
    );
    let j_overlap_a = insert_job(
        "overlap-work",
        "claude",
        "/wt/ov",
        "failed",
        "2026-11-30T03:00:00Z",
        Some("2026-11-30T03:10:00Z"),
    );
    let _j_overlap_b = insert_job(
        "overlap-work",
        "claude",
        "/wt/ov",
        "succeeded",
        "2026-11-30T03:05:00Z",
        Some("2026-11-30T03:12:00Z"),
    );
    drop(conn);

    // 4. Verify live HTTP /api/snapshot & /api/job?id= expose "job.retry_chain" + all 6 fields
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_raw = |raw: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(raw.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() {
            buf[split + 4..].to_vec()
        } else {
            Vec::new()
        };
        (h, b)
    };

    let (snap_h, snap_b) = http_raw(&format!(
        "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"), "{snap_h}");
    let snap_v: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    let caps: Vec<&str> = snap_v["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(
        caps.contains(&"job.retry_chain"),
        "missing job.retry_chain capability: {caps:?}"
    );

    let jobs_arr = snap_v["jobs"].as_array().unwrap();
    let find_job = |id: i64| -> &serde_json::Value {
        jobs_arr
            .iter()
            .find(|j| j["id"].as_i64() == Some(id))
            .unwrap_or_else(|| panic!("missing job #{id} in snapshot"))
    };

    // Explicit --retries link
    let jf = find_job(j_fail.id);
    assert_eq!(jf["status"], "failed");
    assert_eq!(jf["effective_state"], "retried");
    assert_eq!(jf["superseded_by_job_id"], j_exp_retry.id);
    assert_eq!(jf["latest_job_id"], j_exp_retry.id);
    assert_eq!(jf["latest_job_status"], "succeeded");
    assert_eq!(jf["retry_link_source"], "explicit");

    // 3-hop inferred chain (#j_inf1 -> #j_inf2 -> #j_inf3)
    let ji1 = find_job(j_inf1);
    assert_eq!(ji1["status"], "failed");
    assert_eq!(ji1["effective_state"], "retried");
    assert_eq!(ji1["superseded_by_job_id"], j_inf2);
    assert_eq!(ji1["latest_job_id"], j_inf3);
    assert_eq!(ji1["latest_job_status"], "succeeded");
    assert_eq!(ji1["retry_link_source"], "inferred");

    let ji2 = find_job(j_inf2);
    assert_eq!(ji2["retried_from_job_id"], j_inf1);
    assert_eq!(ji2["superseded_by_job_id"], j_inf3);
    assert_eq!(ji2["latest_job_id"], j_inf3);
    assert_eq!(ji2["effective_state"], "retried");

    let ji3 = find_job(j_inf3);
    assert_eq!(ji3["retried_from_job_id"], j_inf2);
    assert!(ji3["superseded_by_job_id"].is_null());
    assert_eq!(ji3["effective_state"], "succeeded");

    // Explicit link to a FAILED retry: predecessor is "retried", terminal failure stays "failed"!
    let jma = find_job(j_man_a);
    assert_eq!(jma["status"], "stopped");
    assert_eq!(jma["effective_state"], "retried");
    assert_eq!(jma["superseded_by_job_id"], j_man_b);
    assert_eq!(jma["latest_job_id"], j_man_b);
    assert_eq!(jma["latest_job_status"], "failed");
    assert_eq!(jma["retry_link_source"], "explicit");
    let jmb = find_job(j_man_b);
    assert_eq!(jmb["status"], "failed");
    assert_eq!(jmb["effective_state"], "failed");
    assert!(jmb["superseded_by_job_id"].is_null());
    assert_eq!(jmb["retried_from_job_id"], j_man_a);

    // Negative cases stayed unlinked & failed
    for neg_id in [j_step1, j_overlap_a] {
        let jn = find_job(neg_id);
        assert_eq!(jn["effective_state"], "failed");
        assert!(jn["superseded_by_job_id"].is_null());
        assert!(jn["retry_link_source"].is_null());
    }

    // Single-job endpoint GET /api/job?id= also returns enriched retry chain
    let (single_h, single_b) = http_raw(&format!(
        "GET /api/job?id={j_inf1} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
        addr.port(),
        keys.operator_token
    ));
    assert!(single_h.starts_with("HTTP/1.1 200 OK"), "{single_h}");
    let single_v: serde_json::Value = serde_json::from_slice(&single_b).unwrap();
    assert_eq!(single_v["effective_state"], "retried");
    assert_eq!(single_v["superseded_by_job_id"], j_inf2);
    assert_eq!(single_v["latest_job_id"], j_inf3);
    assert_eq!(single_v["latest_job_status"], "succeeded");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_review77_retry_chain_cross_peer_beyond_100_window_and_duplicate_rejection() {
    use peerswarm::{jobs, push, server};
    use rusqlite::params;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    let insert_job = |name: &str,
                      peer: &str,
                      workdir: &str,
                      status: &str,
                      started_at: &str,
                      finished_at: Option<&str>|
     -> i64 {
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, command, workdir, log_path, exit_file, status, started_at, finished_at)
             VALUES (?1, ?2, 'local', ?3, 'echo test', ?4, '/tmp/j.log', '/tmp/j.exit', ?5, ?6, ?7)",
            params![
                name,
                format!("u-{name}-{started_at}"),
                peer,
                workdir,
                status,
                started_at,
                finished_at
            ],
        )
        .unwrap();
        conn.last_insert_rowid()
    };

    // 1. Older 3-hop explicit chain (#old_a -> #old_b -> #old_c) that will be pushed OUTSIDE
    //    the 100-job snapshot cap by 110 newer filler jobs!
    let old_a = insert_job(
        "ancient-orig",
        "claude",
        "/wt/ancient",
        "failed",
        "2026-11-20T01:00:00Z",
        Some("2026-11-20T01:05:00Z"),
    );
    let old_b = insert_job(
        "ancient-retry-1",
        "claude",
        "/wt/ancient",
        "failed",
        "2026-11-20T01:10:00Z",
        Some("2026-11-20T01:15:00Z"),
    );
    let old_c = insert_job(
        "ancient-retry-2",
        "codex",
        "/wt/ancient-codex",
        "succeeded",
        "2026-11-20T01:20:00Z",
        Some("2026-11-20T01:25:00Z"),
    );
    jobs::link_retry_job(&conn, old_a, old_b).unwrap();
    jobs::link_retry_job(&conn, old_b, old_c).unwrap();

    // Duplicate explicit successor & duplicate explicit predecessor MUST be rejected (Review #77 I1)
    let dup_err = jobs::link_retry_job(&conn, old_a, old_c).unwrap_err();
    assert!(
        dup_err.to_string().contains("already explicitly retried")
            || dup_err.to_string().contains("already explicitly retries"),
        "expected duplicate explicit rejection, got: {dup_err:#}"
    );
    let dup_run_err = jobs::run_job(
        &ws,
        &conn,
        jobs::RunJobArgs {
            lane: None,
            colab: None,
            name: "dup-retries-flag".into(),
            peer_id: Some("claude".into()),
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
            retried_from_job_id: Some(old_a),
            command: vec!["true".into()],
        },
    )
    .unwrap_err();
    assert!(
        dup_run_err.to_string().contains("already explicitly retried"),
        "expected duplicate --retries rejection, got: {dup_run_err:#}"
    );

    // Insert 110 filler jobs so old_a/old_b/old_c fall outside the 100-job snapshot cap
    for i in 0..110 {
        insert_job(
            &format!("filler-{i:03}"),
            "agy",
            "/wt/filler",
            "succeeded",
            &format!("2026-11-25T00:{:02}:{:02}Z", i / 60, i % 60),
            Some(&format!("2026-11-25T00:{:02}:{:02}Z", i / 60, i % 60)),
        );
    }

    // 2. Explicit CROSS-PEER retry: claude failed #x_a explicitly retried by codex succeeded #x_b
    let x_a = insert_job(
        "cross-peer-orig",
        "claude",
        "/wt/cross-claude",
        "failed",
        "2026-11-30T04:00:00Z",
        Some("2026-11-30T04:05:00Z"),
    );
    let x_b = insert_job(
        "cross-peer-takeover",
        "codex",
        "/wt/cross-codex",
        "succeeded",
        "2026-11-30T04:10:00Z",
        Some("2026-11-30T04:15:00Z"),
    );
    jobs::link_retry_job(&conn, x_a, x_b).unwrap();

    // 3. Inferred retry on claude: #inf_a (failed) -> #inf_b (running)
    let inf_a = insert_job(
        "consistent-gate",
        "claude",
        "/wt/cons",
        "failed",
        "2026-11-30T05:00:00Z",
        Some("2026-11-30T05:05:00Z"),
    );
    let inf_b = insert_job(
        "consistent-gate-r2",
        "claude",
        "/wt/cons",
        "running",
        "2026-11-30T05:08:00Z",
        None,
    );

    // 4. Mixed cross-scope chain (Review #79 I1):
    //    mix_a -> mix_b (inferred in scope X: claude,/wt/scope-x)
    //    mix_b -> mix_c (explicit cross-scope to Y: codex,/wt/scope-y)
    //    mix_c -> mix_d (inferred in scope Y: codex,/wt/scope-y)
    let mix_a = insert_job(
        "mixed-chain-job",
        "claude",
        "/wt/scope-x",
        "failed",
        "2026-11-30T06:00:00Z",
        Some("2026-11-30T06:05:00Z"),
    );
    let mix_b = insert_job(
        "mixed-chain-job-r2",
        "claude",
        "/wt/scope-x",
        "failed",
        "2026-11-30T06:06:00Z",
        Some("2026-11-30T06:10:00Z"),
    );
    let mix_c = insert_job(
        "mixed-takeover",
        "codex",
        "/wt/scope-y",
        "failed",
        "2026-11-30T06:12:00Z",
        Some("2026-11-30T06:16:00Z"),
    );
    let mix_d = insert_job(
        "mixed-takeover-r2",
        "codex",
        "/wt/scope-y",
        "succeeded",
        "2026-11-30T06:18:00Z",
        Some("2026-11-30T06:22:00Z"),
    );
    jobs::link_retry_job(&conn, mix_b, mix_c).unwrap();
    drop(conn);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_json = |path: &str| -> serde_json::Value {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        );
        s.write_all(req.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        assert!(h.starts_with("HTTP/1.1 200 OK"), "{path}: {h}");
        serde_json::from_slice(&buf[split + 4..]).unwrap()
    };

    // (a) Beyond-100-window old_a STILL resolves full explicit chain old_a -> old_b -> old_c in /api/job!
    let old_v = http_json(&format!("/api/job?id={old_a}"));
    assert_eq!(old_v["status"], "failed");
    assert_eq!(old_v["effective_state"], "retried");
    assert_eq!(old_v["superseded_by_job_id"], old_b);
    assert_eq!(old_v["latest_job_id"], old_c);
    assert_eq!(old_v["latest_job_status"], "succeeded");
    assert_eq!(old_v["retry_link_source"], "explicit");

    // (b) /api/snapshot, /api/peer?id=claude, and /api/job?id= MUST agree 100% on BOTH
    //     explicit cross-peer retry (x_a -> x_b) AND inferred retry (inf_a -> inf_b)!
    let snap = http_json("/api/snapshot");
    let peer_claude = http_json("/api/peer?id=claude");
    let job_xa = http_json(&format!("/api/job?id={x_a}"));
    let job_infa = http_json(&format!("/api/job?id={inf_a}"));

    let retry_tuple = |v: &serde_json::Value| {
        (
            v["retried_from_job_id"].clone(),
            v["superseded_by_job_id"].clone(),
            v["latest_job_id"].clone(),
            v["latest_job_status"].clone(),
            v["retry_link_source"].clone(),
            v["effective_state"].clone(),
        )
    };
    fn find_in(arr: &serde_json::Value, id: i64) -> &serde_json::Value {
        arr.as_array()
            .unwrap()
            .iter()
            .find(|j| j["id"].as_i64() == Some(id))
            .unwrap_or_else(|| panic!("missing job #{id}"))
    }

    let snap_xa = find_in(&snap["jobs"], x_a);
    let peer_xa = find_in(&peer_claude["jobs"], x_a);
    assert_eq!(snap_xa["effective_state"], "retried");
    assert_eq!(snap_xa["superseded_by_job_id"], x_b);
    assert_eq!(snap_xa["latest_job_id"], x_b);
    assert_eq!(snap_xa["latest_job_status"], "succeeded");
    assert_eq!(snap_xa["retry_link_source"], "explicit");
    assert_eq!(retry_tuple(snap_xa), retry_tuple(peer_xa));
    assert_eq!(retry_tuple(snap_xa), retry_tuple(&job_xa));

    let snap_infa = find_in(&snap["jobs"], inf_a);
    let peer_infa = find_in(&peer_claude["jobs"], inf_a);
    assert_eq!(snap_infa["effective_state"], "retried");
    assert_eq!(snap_infa["superseded_by_job_id"], inf_b);
    assert_eq!(snap_infa["latest_job_id"], inf_b);
    assert_eq!(snap_infa["latest_job_status"], "running");
    assert_eq!(snap_infa["retry_link_source"], "inferred");
    assert_eq!(retry_tuple(snap_infa), retry_tuple(peer_infa));
    assert_eq!(retry_tuple(snap_infa), retry_tuple(&job_infa));

    // (c) Mixed cross-scope chain A -> B (inferred X) -> C (explicit to Y) -> D (inferred Y):
    //     /api/snapshot, /api/peer?id=claude, AND /api/job?id=mix_a MUST ALL resolve latest_job_id == mix_d!
    let job_mix_a = http_json(&format!("/api/job?id={mix_a}"));
    let snap_mix_a = find_in(&snap["jobs"], mix_a);
    let peer_mix_a = find_in(&peer_claude["jobs"], mix_a);
    assert_eq!(snap_mix_a["effective_state"], "retried");
    assert_eq!(snap_mix_a["superseded_by_job_id"], mix_b);
    assert_eq!(snap_mix_a["latest_job_id"], mix_d);
    assert_eq!(snap_mix_a["latest_job_status"], "succeeded");
    assert_eq!(snap_mix_a["retry_link_source"], "inferred");
    assert_eq!(retry_tuple(snap_mix_a), retry_tuple(peer_mix_a));
    assert_eq!(retry_tuple(snap_mix_a), retry_tuple(&job_mix_a));

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_chat_attachments_upload_serve_thumbnails_files_chat_and_summarizer() {
    use image::codecs::png::PngEncoder;
    use image::{ImageBuffer, ImageEncoder, Rgba};
    use peerswarm::{artifact, mail, push, server, summarizer};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // Pre-create a regular non-attachment markdown artifact to verify chat send rejects it (400)
    // before any chat_attachments exist (proving artifacts.id is never conflated with chat_attachments.id)
    let regular_art_id = {
        let conn = open_workspace_db(&ws).unwrap();
        let (art, _) = artifact::put_artifact(
            &ws,
            &conn,
            "regular-note.md",
            None,
            Some("# regular markdown"),
            "note",
            None,
            Some("claude"),
            "regular note",
        )
        .unwrap();
        art.id
    };

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_bytes = |head: &str, body: &[u8]| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(head.as_bytes()).unwrap();
        if !body.is_empty() {
            s.write_all(body).unwrap();
        }
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() {
            buf[split + 4..].to_vec()
        } else {
            Vec::new()
        };
        (h, b)
    };

    // 1. Snapshot advertises "chat.attachments"
    let (snap0_h, snap0_b) = http_bytes(
        &format!(
            "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(snap0_h.starts_with("HTTP/1.1 200 OK"), "{snap0_h}");
    let snap0: serde_json::Value = serde_json::from_slice(&snap0_b).unwrap();
    let caps: Vec<&str> = snap0["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(caps.contains(&"chat.attachments"), "missing chat.attachments: {caps:?}");

    // Before any chat attachment is uploaded, referencing a regular note artifact ID MUST fail (400)
    {
        let p = serde_json::json!({ "to": "claude", "body": "x", "attachments": [regular_art_id] }).to_string();
        let (bh, _) = http_bytes(
            &format!(
                "POST /api/operator/send HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
                addr.port(),
                addr.port(),
                keys.operator_token,
                p.len()
            ),
            p.as_bytes(),
        );
        assert!(bh.starts_with("HTTP/1.1 400 Bad Request"), "regular artifact id must fail: {bh}");
    }

    // 2. Upload an 800x400 PNG screenshot -> 201 Created with exact unified shape
    let img_buf: ImageBuffer<Rgba<u8>, Vec<u8>> =
        ImageBuffer::from_pixel(800, 400, Rgba([30, 140, 210, 255]));
    let mut png_bytes = Vec::new();
    PngEncoder::new(&mut png_bytes)
        .write_image(&img_buf, 800, 400, image::ExtendedColorType::Rgba8)
        .unwrap();

    let (up_img_h, up_img_b) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: image/png\r\nX-Filename: ../../my%20shot.png\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            png_bytes.len()
        ),
        &png_bytes,
    );
    assert!(up_img_h.starts_with("HTTP/1.1 201 Created"), "{up_img_h}");
    let att_img: serde_json::Value = serde_json::from_slice(&up_img_b).unwrap();
    let img_id = att_img["id"].as_i64().unwrap();
    assert_eq!(att_img["category"], "image");
    assert_eq!(att_img["name"], "my shot.png");
    assert_eq!(att_img["mime"], "image/png");
    assert_eq!(att_img["width"], 800);
    assert_eq!(att_img["height"], 400);
    assert_eq!(att_img["url"], format!("/api/operator/attachments/{img_id}"));
    assert_eq!(
        att_img["thumb_url"],
        format!("/api/operator/attachments/{img_id}?w=320")
    );
    assert_eq!(att_img["sha256"].as_str().unwrap().len(), 64);

    // 2b. Re-uploading identical bytes with a different X-Filename produces a fresh immutable ID
    //     sharing content-addressed bytes without mutating the first upload's name (Review #85 I1)
    let (up_img2_h, up_img2_b) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: image/png\r\nX-Filename: second-copy.png\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            png_bytes.len()
        ),
        &png_bytes,
    );
    assert!(up_img2_h.starts_with("HTTP/1.1 201 Created"), "{up_img2_h}");
    let att_img2: serde_json::Value = serde_json::from_slice(&up_img2_b).unwrap();
    let img2_id = att_img2["id"].as_i64().unwrap();
    assert_ne!(img2_id, img_id);
    assert_eq!(att_img2["sha256"], att_img["sha256"]);
    assert_eq!(att_img2["path"], att_img["path"]);
    assert_eq!(att_img2["name"], "second-copy.png");

    // 3. Unauthenticated GET /api/operator/attachments/<id> & ?w=320 -> 401 Unauthorized!
    let (unauth_h, _) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{img_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n",
            addr.port()
        ),
        &[],
    );
    assert!(unauth_h.starts_with("HTTP/1.1 401 Unauthorized"), "{unauth_h}");
    let (unauth_th, _) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{img_id}?w=320 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n",
            addr.port()
        ),
        &[],
    );
    assert!(unauth_th.starts_with("HTTP/1.1 401 Unauthorized"), "{unauth_th}");

    // 4. Authenticated GET original & quantized ?w=320 thumbnail -> security headers + width==320
    let (get_img_h, get_img_b) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{img_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(get_img_h.starts_with("HTTP/1.1 200 OK"), "{get_img_h}");
    assert!(get_img_h.contains("Content-Type: image/png"));
    assert!(get_img_h.contains("Content-Disposition: inline; filename=\"my_shot.png\""));
    assert!(get_img_h.contains("X-Content-Type-Options: nosniff"));
    assert!(get_img_h.contains("Cache-Control: private, no-store"));
    assert!(get_img_h.contains("Content-Security-Policy: default-src 'none'; sandbox"));
    assert_eq!(image::load_from_memory(&get_img_b).unwrap().width(), 800);

    let (get_img2_h, _) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{img2_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(get_img2_h.contains("Content-Disposition: inline; filename=\"second-copy.png\""));

    let (get_th_h, get_th_b) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{img_id}?w=320 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(get_th_h.starts_with("HTTP/1.1 200 OK"), "{get_th_h}");
    assert!(get_th_h.contains("X-Content-Type-Options: nosniff"));
    let th_decoded = image::load_from_memory(&get_th_b).unwrap();
    assert_eq!(th_decoded.width(), 320);
    assert_eq!(th_decoded.height(), 160);

    // 5. Safe file uploads: .html (MUST serve as text/plain + attachment!), .pdf, .zip, .tar.gz
    let html_bytes = b"<html><body><script>alert(1)</script></body></html>";
    let (up_html_h, up_html_b) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: text/html\r\nX-Filename: page.html\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            html_bytes.len()
        ),
        html_bytes,
    );
    assert!(up_html_h.starts_with("HTTP/1.1 201 Created"), "{up_html_h}");
    let att_html: serde_json::Value = serde_json::from_slice(&up_html_b).unwrap();
    let html_id = att_html["id"].as_i64().unwrap();
    assert_eq!(att_html["category"], "text");
    assert_eq!(att_html["mime"], "text/plain; charset=utf-8");
    assert!(att_html["width"].is_null());
    assert!(att_html["thumb_url"].is_null());

    let (get_html_h, _) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{html_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(get_html_h.starts_with("HTTP/1.1 200 OK"), "{get_html_h}");
    assert!(get_html_h.contains("Content-Type: text/plain; charset=utf-8"));
    assert!(get_html_h.contains("Content-Disposition: attachment; filename=\"page.html\""));
    assert!(get_html_h.contains("Content-Security-Policy: default-src 'none'; sandbox"));

    let pdf_bytes = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n";
    let (up_pdf_h, up_pdf_b) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: application/pdf\r\nX-Filename: spec.pdf\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            pdf_bytes.len()
        ),
        pdf_bytes,
    );
    assert!(up_pdf_h.starts_with("HTTP/1.1 201 Created"), "{up_pdf_h}");
    let pdf_id = serde_json::from_slice::<serde_json::Value>(&up_pdf_b).unwrap()["id"]
        .as_i64()
        .unwrap();
    let (get_pdf_h, _) = http_bytes(
        &format!(
            "GET /api/operator/attachments/{pdf_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(get_pdf_h.contains("Content-Type: application/pdf"));
    assert!(get_pdf_h.contains("Content-Disposition: attachment; filename=\"spec.pdf\""));

    let zip_bytes = b"PK\x03\x04\x14\x00\x00\x00\x00\x00dummyzip";
    let (up_zip_h, up_zip_b) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: application/zip\r\nX-Filename: logs.zip\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            zip_bytes.len()
        ),
        zip_bytes,
    );
    assert!(up_zip_h.starts_with("HTTP/1.1 201 Created"), "{up_zip_h}");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&up_zip_b).unwrap()["category"],
        "archive"
    );

    let gz_bytes = b"\x1f\x8b\x08\x00\x00\x00\x00\x00dummygz";
    let (up_gz_h, _) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: application/gzip\r\nX-Filename: bundle.tar.gz\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            gz_bytes.len()
        ),
        gz_bytes,
    );
    assert!(up_gz_h.starts_with("HTTP/1.1 201 Created"), "{up_gz_h}");

    // 6. Security rejections: corrupt image (400), NUL fake .txt (400), SVG/HEIC/.exe (415), >25 MiB (413)
    // Use a separate operator session cookie for rejection & rate-limit probes so token bucket stays fresh
    let (sess_h, _) = http_bytes(
        &format!(
            "POST /api/operator/session HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: 2\r\n\r\n{{}}",
            addr.port(),
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let sess_cookie = sess_h
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("set-cookie:"))
        .unwrap()
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .split(';')
        .next()
        .unwrap()
        .to_string();

    let (bad_img_h, _) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nCookie: {sess_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Type: image/png\r\nContent-Length: 12\r\n\r\n",
            addr.port(),
            addr.port()
        ),
        b"not-a-png!!!",
    );
    assert!(bad_img_h.starts_with("HTTP/1.1 400 Bad Request"), "{bad_img_h}");

    let (nul_txt_h, _) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nCookie: {sess_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Type: text/plain\r\nX-Filename: fake.txt\r\nContent-Length: 6\r\n\r\n",
            addr.port(),
            addr.port()
        ),
        b"abc\x00de",
    );
    assert!(nul_txt_h.starts_with("HTTP/1.1 400 Bad Request"), "{nul_txt_h}");

    for (ct, fname, payload) in [
        ("image/heic", "pic.heic", b"fakeheic".as_slice()),
        ("image/svg+xml", "xss.svg", b"<svg/>".as_slice()),
        ("text/plain", "evil.exe", b"MZhello".as_slice()),
        ("image/png", "spoof.pdf", png_bytes.as_slice()),
        ("application/pdf", "spoof.png", pdf_bytes.as_slice()),
    ] {
        let (h, _) = http_bytes(
            &format!(
                "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nCookie: {sess_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Type: {ct}\r\nX-Filename: {fname}\r\nContent-Length: {}\r\n\r\n",
                addr.port(),
                addr.port(),
                payload.len()
            ),
            payload,
        );
        assert!(
            h.starts_with("HTTP/1.1 415 Unsupported Media Type"),
            "{ct}/{fname} must be 415: {h}"
        );
    }

    // >25 MiB Content-Length rejected immediately with 413 Payload Too Large (no body sent!)
    let (big_h, _) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nCookie: {sess_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Type: image/png\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            artifact::MAX_ATTACHMENT_UPLOAD_BYTES + 1
        ),
        &[],
    );
    assert!(big_h.starts_with("HTTP/1.1 413 Payload Too Large"), "{big_h}");

    // 7. Chat send with attachments + empty body -> delivers Attachment: <abs_path> line,
    //    emits hydrated attachments in live chat SSE event, and hydrates snapshot!
    let mut sse_stream = TcpStream::connect(addr).unwrap();
    sse_stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    sse_stream
        .write_all(
            format!(
                "GET /api/stream?slim=1 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
                addr.port(),
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
    thread::sleep(Duration::from_millis(200));

    let chat_empty_body = serde_json::json!({
        "to": "claude",
        "body": "",
        "attachments": [img_id],
    })
    .to_string();
    let (send1_h, send1_b) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            chat_empty_body.len()
        ),
        chat_empty_body.as_bytes(),
    );
    assert!(send1_h.starts_with("HTTP/1.1 200 OK"), "{send1_h}");
    let send1_v: serde_json::Value = serde_json::from_slice(&send1_b).unwrap();
    let msg1 = &send1_v["messages"][0];
    let msg1_id = msg1["id"].as_i64().unwrap();
    assert_eq!(msg1["subject"], "[1 screenshot]");
    let msg1_body = msg1["body"].as_str().unwrap();
    assert!(
        msg1_body.starts_with("Attachment: /")
            && msg1_body.contains("operator-uploads/")
            && msg1_body.contains("image/png, 800x400")
            && msg1_body.contains("original: my shot.png"),
        "unexpected delivered body: {msg1_body}"
    );
    assert_eq!(msg1["attachments"][0]["id"], img_id);
    assert_eq!(msg1["attachments"][0]["name"], "my shot.png");

    // Verify SSE `event: chat` frame carries hydrated `attachments[]` (Review #85 N1)
    {
        use std::io::BufRead;
        let mut reader = std::io::BufReader::new(sse_stream);
        let mut line = String::new();
        let mut in_chat_event = false;
        let mut found_sse_att = false;
        let deadline = std::time::Instant::now() + Duration::from_secs(4);
        while std::time::Instant::now() < deadline {
            line.clear();
            let n = reader.read_line(&mut line).unwrap_or(0);
            if n == 0 {
                break;
            }
            let t = line.trim();
            if t == "event: chat" {
                in_chat_event = true;
            } else if in_chat_event && t.starts_with("data: ") {
                let ev: serde_json::Value = serde_json::from_str(&t[6..]).unwrap();
                if ev["message"]["id"].as_i64() == Some(msg1_id) {
                    assert_eq!(ev["message"]["attachments"][0]["id"], img_id);
                    assert_eq!(ev["message"]["attachments"][0]["name"], "my shot.png");
                    assert_eq!(
                        ev["message"]["attachments"][0]["thumb_url"],
                        format!("/api/operator/attachments/{img_id}?w=320")
                    );
                    found_sse_att = true;
                    break;
                }
                in_chat_event = false;
            } else if t.is_empty() {
                in_chat_event = false;
            }
        }
        assert!(found_sse_att, "expected chat SSE event with hydrated attachments for msg #{msg1_id}");
    }

    // Coordinator mail inbox receives the exact Attachment: line + attachments[]
    {
        let conn = open_workspace_db(&ws).unwrap();
        let inbox_msgs = mail::inbox(&conn, "claude", true, 10).unwrap();
        let m = inbox_msgs.iter().find(|m| m.id == msg1_id).unwrap();
        assert!(m.body.contains("Attachment: /"));
        assert_eq!(m.attachments.len(), 1);
        assert_eq!(m.attachments[0].id, img_id);
    }

    // Chat send with text + file attachment via /api/operator/send
    let chat_text_body = serde_json::json!({
        "to": "claude",
        "kind": "chat",
        "body": "See attached HTML capture",
        "attachments": [html_id],
    })
    .to_string();
    let (send2_h, _) = http_bytes(
        &format!(
            "POST /api/operator/send HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            chat_text_body.len()
        ),
        chat_text_body.as_bytes(),
    );
    assert!(send2_h.starts_with("HTTP/1.1 200 OK"), "{send2_h}");

    // Reject >4 attachments, duplicates, and unknown ID (400)
    for bad_atts in [
        serde_json::json!([img_id, img2_id, html_id, pdf_id, 999999]),
        serde_json::json!([img_id, img_id]),
        serde_json::json!([999999]),
    ] {
        let p = serde_json::json!({ "to": "claude", "body": "x", "attachments": bad_atts }).to_string();
        let (bh, _) = http_bytes(
            &format!(
                "POST /api/operator/send HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
                addr.port(),
                addr.port(),
                keys.operator_token,
                p.len()
            ),
            p.as_bytes(),
        );
        assert!(bh.starts_with("HTTP/1.1 400 Bad Request"), "bad {bad_atts}: {bh}");
    }

    // Snapshot & GET /api/operator/chat include hydrated attachments[]
    let (_, snap_b) = http_bytes(
        &format!(
            "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let snap_v: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    let snap_m1 = snap_v["mail"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"].as_i64() == Some(msg1_id))
        .unwrap();
    assert_eq!(snap_m1["attachments"][0]["id"], img_id);
    assert_eq!(
        snap_m1["attachments"][0]["thumb_url"],
        format!("/api/operator/attachments/{img_id}?w=320")
    );

    let (_, chat_b) = http_bytes(
        &format!(
            "GET /api/operator/chat?peer=claude HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let chat_v: serde_json::Value = serde_json::from_slice(&chat_b).unwrap();
    let chat_m1 = chat_v["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"].as_i64() == Some(msg1_id))
        .unwrap();
    assert_eq!(chat_m1["attachments"][0]["id"], img_id);

    // 8. DeepSeek / summarizer exclusion: NEVER send operator-uploads paths or image bytes,
    //    attachment-only messages produce ZERO LLM jobs, and GET /api/summary returns local summary!
    {
        let conn = open_workspace_db(&ws).unwrap();
        let existing = summarizer::load_summary_map(&conn).unwrap();
        let pending = summarizer::collect_all_pending_jobs(&ws, &conn, &existing, false).unwrap();
        for job in &pending {
            assert!(
                !job.user_prompt.contains("operator-uploads/")
                    && !job.user_prompt.contains("Attachment:"),
                "summarizer prompt leaked upload path: {}",
                job.user_prompt
            );
            assert!(
                !(job.entity_type == "mail" && job.entity_id == msg1_id.to_string()),
                "attachment-only message must NOT enqueue a DeepSeek LLM job"
            );
        }
        let img_rel = att_img["path"].as_str().unwrap();
        match summarizer::lookup_or_request_summary(&ws, &conn, "artifact", img_rel).unwrap() {
            summarizer::SummaryLookupOutcome::Ready(s) => {
                assert_eq!(s.model, "local");
                assert_eq!(s.source.as_deref(), Some("local"));
            }
            other => panic!("expected immediate local summary for uploaded image, got {other:?}"),
        }
        let req_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM summary_requests", [], |r| r.get(0))
            .unwrap();
        assert_eq!(req_cnt, 0, "upload artifact summary must never enqueue summary_requests");
    }

    // 9. Upload rate limit: >10 uploads/min on the same session cookie -> 429 Too Many Requests + Retry-After
    // (sess_cookie already used 6 hits in step 6 -> 4 more succeed/fail, 11th hits 429!)
    let mut got_429 = false;
    for _ in 0..8 {
        let (h, b) = http_bytes(
            &format!(
                "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nCookie: {sess_cookie}\r\nX-PeerSwarm-Session: 1\r\nContent-Type: text/plain\r\nX-Filename: rl.txt\r\nContent-Length: 2\r\n\r\n",
                addr.port(),
                addr.port()
            ),
            b"ok",
        );
        if h.starts_with("HTTP/1.1 429 Too Many Requests") {
            assert!(h.contains("Retry-After:"));
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&b).unwrap()["code"],
                "rate_limited"
            );
            got_429 = true;
            break;
        }
    }
    assert!(got_429, "expected 429 after 10 uploads/min on same session");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_contextual_chat_refs_rich_item_detail_and_context_discussion() {
    use image::codecs::png::PngEncoder;
    use image::{ImageBuffer, ImageEncoder, Rgba};
    use peerswarm::{artifact, mail, merge, pm, push, review, server};
    use std::io::{BufRead, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();

    // Seed workspace entities: milestone, parent, blocker, main item, dependent item, comment,
    // artifact, merge, review, and a 2-job retry chain linked to the main item.
    let (main_item_id, other_item_id, blocker_id, blocked_id, rev_id, mg_id, art_id, art_rel, job1_id, job2_id) = {
        let conn = open_workspace_db(&ws).unwrap();
        let ms = pm::create_milestone(&conn, "M-Context", "Contextual chat milestone", true, None, None).unwrap();
        let parent = pm::create_item(
            &conn,
            pm::CreateItemInput {
                title: "Parent epic",
                body: "Epic body",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: Some(&ms.title),
                parent_id: None,
                owner_peer: Some("agy"),
                created_by: "operator",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        let blocker = pm::create_item(
            &conn,
            pm::CreateItemInput {
                title: "Blocker item",
                body: "Must finish first",
                kind: "task",
                priority: "p1",
                tier: "standard",
                milestone: Some(&ms.title),
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "operator",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        let main_it = pm::create_item(
            &conn,
            pm::CreateItemInput {
                title: "Contextual chat and item detail",
                body: "Full detailed specification body for item detail page.",
                kind: "feature",
                priority: "p0",
                tier: "standard",
                milestone: Some(&ms.title),
                parent_id: Some(parent.id),
                owner_peer: Some("agy"),
                created_by: "operator",
                branch: Some("work/agy/dashboard-contextual-chat"),
                labels: "dashboard,chat",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        let main_it = pm::update_item(
            &conn,
            main_it.id,
            pm::UpdateItemInput {
                status: Some("in_progress"),
                gh_issue_number: Some(42),
                gh_pr_number: Some(99),
                actor: "agy",
                ..Default::default()
            },
        )
        .unwrap();
        let blocked = pm::create_item(
            &conn,
            pm::CreateItemInput {
                title: "Follow-up UI item",
                body: "Depends on server API",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: Some(&ms.title),
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "operator",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        pm::add_dep(&conn, blocker.id, main_it.id).unwrap();
        pm::add_dep(&conn, main_it.id, blocked.id).unwrap();
        pm::add_comment(&conn, main_it.id, "claude", "Board note: API shape looks clean.").unwrap();

        let (art, _) = artifact::put_artifact(
            &ws,
            &conn,
            "contextual-design.md",
            None,
            Some("# Design doc\nSUPER_LONG_REPORT_BODY_NEVER_INLINE"),
            "design",
            Some(main_it.id),
            Some("agy"),
            "Combined contextual chat design",
        )
        .unwrap();

        let mg = merge::enqueue_merge(
            &conn,
            Some(main_it.id),
            "work/agy/dashboard-contextual-chat",
            "dev",
            Some("deadbeef"),
            "agy",
            "Phase 1 contextual chat server",
            Some(99),
        )
        .unwrap();

        let rv_req = review::request_review(
            &ws,
            &conn,
            review::RequestReviewInput {
                kind: "code",
                merge_id: Some(mg.id),
                item_id: Some(main_it.id),
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                branch: Some("work/agy/dashboard-contextual-chat"),
                head_sha: Some("deadbeef"),
                artifact_path: Some(&art.rel_path),
                summary: "Review phase 1 server",
                engine: "auto",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        let rv = review::submit_review(
            &ws,
            &conn,
            review::SubmitReviewInput {
                id: rv_req.reviews[0].id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "Clean implementation",
                report_path: Some(&art.rel_path),
                send_mail: false,
            },
        )
        .unwrap();

        // Insert a failed job + explicit retry job linked to main_it to verify retry-chain enrichment
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, exit_code, notify_master, started_at, finished_at)
             VALUES ('ctx-gate', 'ps-ctx-1', 'local', 'agy', ?1, '/tmp', '[]', 'cargo test', '/tmp/j1.log', '/tmp/j1.exit', 'failed', 1, 0, '2026-11-30T01:00:00Z', '2026-11-30T01:05:00Z')",
            rusqlite::params![main_it.id],
        )
        .unwrap();
        let j1 = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, item_id, workdir, locks_json, command, log_path, exit_file, status, exit_code, notify_master, started_at, finished_at, retried_from_job_id)
             VALUES ('ctx-gate-r2', 'ps-ctx-2', 'local', 'agy', ?1, '/tmp', '[]', 'cargo test', '/tmp/j2.log', '/tmp/j2.exit', 'succeeded', 0, 0, '2026-11-30T01:10:00Z', '2026-11-30T01:15:00Z', ?2)",
            rusqlite::params![main_it.id, j1],
        )
        .unwrap();
        let j2 = conn.last_insert_rowid();

        (main_it.id, blocked.id, blocker.id, blocked.id, rv.id, mg.id, art.id, art.rel_path, j1, j2)
    };

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let handle = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&ver);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_bytes = |head: &str, body: &[u8]| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(head.as_bytes()).unwrap();
        if !body.is_empty() {
            s.write_all(body).unwrap();
        }
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() {
            buf[split + 4..].to_vec()
        } else {
            Vec::new()
        };
        (h, b)
    };

    // 1. Capabilities include "chat.context" and "item.detail"
    let (snap0_h, snap0_b) = http_bytes(
        &format!(
            "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(snap0_h.starts_with("HTTP/1.1 200 OK"), "{snap0_h}");
    let snap0: serde_json::Value = serde_json::from_slice(&snap0_b).unwrap();
    let caps: Vec<&str> = snap0["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(caps.contains(&"chat.context"), "missing chat.context: {caps:?}");
    assert!(caps.contains(&"item.detail"), "missing item.detail: {caps:?}");

    // 2. Auth gate: unauthenticated GET /api/item & /api/context/discussion -> 401 Unauthorized
    for ep in [
        format!("/api/item?id={main_item_id}"),
        format!("/api/context/discussion?kind=item&id={main_item_id}"),
    ] {
        let (h, _) = http_bytes(
            &format!("GET {ep} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n", addr.port()),
            &[],
        );
        assert!(h.starts_with("HTTP/1.1 401 Unauthorized"), "{ep}: {h}");
    }

    // 3. Context ref validation errors (400): unknown kind, missing entity, >4 refs, duplicates
    for bad_refs in [
        serde_json::json!([{ "kind": "unknown", "id": "1" }]),
        serde_json::json!([{ "kind": "item", "id": "999999" }]),
        serde_json::json!([
            { "kind": "item", "id": main_item_id.to_string() },
            { "kind": "review", "id": rev_id.to_string() },
            { "kind": "merge", "id": mg_id.to_string() },
            { "kind": "job", "id": job1_id.to_string() },
            { "kind": "artifact", "id": art_id.to_string() },
        ]),
        serde_json::json!([
            { "kind": "artifact", "id": art_id.to_string() },
            { "kind": "artifact", "id": art_rel },
        ]),
    ] {
        let p = serde_json::json!({
            "to": "claude",
            "body": "checking validation",
            "context_refs": bad_refs,
        })
        .to_string();
        let (h, _) = http_bytes(
            &format!(
                "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
                addr.port(),
                addr.port(),
                keys.operator_token,
                p.len()
            ),
            p.as_bytes(),
        );
        assert!(h.starts_with("HTTP/1.1 400 Bad Request"), "expected 400 for {bad_refs}: {h}");
    }

    // 4. Upload an image attachment so we can test context_refs + attachments together
    let img_buf: ImageBuffer<Rgba<u8>, Vec<u8>> =
        ImageBuffer::from_pixel(120, 80, Rgba([10, 120, 200, 255]));
    let mut png_bytes = Vec::new();
    PngEncoder::new(&mut png_bytes)
        .write_image(&img_buf, 120, 80, image::ExtendedColorType::Rgba8)
        .unwrap();
    let (up_h, up_b) = http_bytes(
        &format!(
            "POST /api/operator/attachments HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Type: image/png\r\nX-Filename: ctx-shot.png\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            png_bytes.len()
        ),
        &png_bytes,
    );
    assert!(up_h.starts_with("HTTP/1.1 201 Created"), "{up_h}");
    let att_id = serde_json::from_slice::<serde_json::Value>(&up_b).unwrap()["id"]
        .as_i64()
        .unwrap();

    // Open SSE stream BEFORE sending contextual chat so we verify live SSE hydration!
    let mut sse_stream = TcpStream::connect(addr).unwrap();
    sse_stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    sse_stream
        .write_all(
            format!(
                "GET /api/stream?slim=1 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
                addr.port(),
                keys.operator_token
            )
            .as_bytes(),
        )
        .unwrap();
    thread::sleep(Duration::from_millis(200));

    // 5. Send contextual chat with item + review + artifact + image attachment + client_id
    let send_payload = serde_json::json!({
        "client_id": "ctx-dedupe-1",
        "to": "claude",
        "body": "Please double-check the review and screenshot.",
        "attachments": [att_id],
        "context_refs": [
            { "kind": "item", "id": main_item_id.to_string() },
            { "kind": "review", "id": rev_id.to_string() },
            { "kind": "artifact", "id": art_id.to_string() }
        ]
    })
    .to_string();
    let (send_h, send_b) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            send_payload.len()
        ),
        send_payload.as_bytes(),
    );
    assert!(send_h.starts_with("HTTP/1.1 200 OK"), "{send_h}");
    let send_v: serde_json::Value = serde_json::from_slice(&send_b).unwrap();
    let sent_msg = &send_v["messages"][0];
    let msg_id = sent_msg["id"].as_i64().unwrap();
    // Stays in standard chronological per-peer thread (NO new context-dependent thread!)
    assert_eq!(sent_msg["thread_id"], "op-claude");
    // Single item context_ref backfilled messages.item_id
    assert_eq!(sent_msg["item_id"], main_item_id);
    // Coordinator-delivered body has concise Context: header + Attachment: line, NEVER inlines report text!
    let sent_body = sent_msg["body"].as_str().unwrap();
    assert!(
        sent_body.starts_with(&format!(
            "Context: Item #{main_item_id} [review] | Review #{rev_id} [approved] | Artifact {art_rel}\n\n"
        )),
        "unexpected Context header in delivered body:\n{sent_body}"
    );
    assert!(sent_body.contains("Attachment: /"));
    assert!(!sent_body.contains("SUPER_LONG_REPORT_BODY_NEVER_INLINE"));
    // Hydrated context_refs & attachments on send response
    assert_eq!(sent_msg["context_refs"].as_array().unwrap().len(), 3);
    assert_eq!(sent_msg["context_refs"][0]["kind"], "item");
    assert_eq!(sent_msg["context_refs"][0]["status"], "review");
    assert_eq!(sent_msg["context_refs"][2]["id"], art_rel);
    assert_eq!(sent_msg["attachments"][0]["id"], att_id);

    // 5b. Dedupe hash MUST distinguish different context_refs for the same client_id + body!
    let (dup_ok_h, _) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            send_payload.len()
        ),
        send_payload.as_bytes(),
    );
    assert!(dup_ok_h.starts_with("HTTP/1.1 200 OK"), "exact retry must succeed: {dup_ok_h}");

    let conflict_payload = serde_json::json!({
        "client_id": "ctx-dedupe-1",
        "to": "claude",
        "body": "Please double-check the review and screenshot.",
        "attachments": [att_id],
        "context_refs": [
            { "kind": "item", "id": other_item_id.to_string() }
        ]
    })
    .to_string();
    let (conf_h, _) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            conflict_payload.len()
        ),
        conflict_payload.as_bytes(),
    );
    assert!(
        conf_h.starts_with("HTTP/1.1 409 Conflict"),
        "different context_refs with same client_id must return 409 Conflict: {conf_h}"
    );

    // 5b2. Canonical JSON v2 hash prevents delimiter-shift collisions between subject & body (Review #110 I1)
    let delim_a = serde_json::json!({
        "client_id": "ctx-delim-shift-1",
        "to": "claude",
        "subject": "a|b",
        "body": "c",
        "context_refs": [{ "kind": "item", "id": other_item_id.to_string() }]
    })
    .to_string();
    let delim_b = serde_json::json!({
        "client_id": "ctx-delim-shift-1",
        "to": "claude",
        "subject": "a",
        "body": "b|c",
        "context_refs": [{ "kind": "item", "id": other_item_id.to_string() }]
    })
    .to_string();
    let (da_h, _) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            delim_a.len()
        ),
        delim_a.as_bytes(),
    );
    assert!(da_h.starts_with("HTTP/1.1 200 OK"), "{da_h}");
    let (db_h, _) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            delim_b.len()
        ),
        delim_b.as_bytes(),
    );
    assert!(
        db_h.starts_with("HTTP/1.1 409 Conflict"),
        "delimiter-shifted subject/body with same client_id must trigger 409 Conflict: {db_h}"
    );

    // 5c. Verify SSE `event: chat` carries hydrated `context_refs[]` + `attachments[]`!
    {
        let mut reader = std::io::BufReader::new(sse_stream);
        let mut line = String::new();
        let mut in_chat = false;
        let mut found = false;
        let deadline = std::time::Instant::now() + Duration::from_secs(4);
        while std::time::Instant::now() < deadline {
            line.clear();
            let n = reader.read_line(&mut line).unwrap_or(0);
            if n == 0 {
                break;
            }
            let t = line.trim();
            if t == "event: chat" {
                in_chat = true;
            } else if in_chat && t.starts_with("data: ") {
                let ev: serde_json::Value = serde_json::from_str(&t[6..]).unwrap();
                if ev["message"]["id"].as_i64() == Some(msg_id) {
                    assert_eq!(ev["message"]["context_refs"].as_array().unwrap().len(), 3);
                    assert_eq!(ev["message"]["context_refs"][0]["kind"], "item");
                    assert_eq!(ev["message"]["context_refs"][0]["id"], main_item_id.to_string());
                    assert_eq!(ev["message"]["attachments"][0]["id"], att_id);
                    found = true;
                    break;
                }
                in_chat = false;
            } else if t.is_empty() {
                in_chat = false;
            }
        }
        assert!(found, "expected chat SSE event with hydrated context_refs for msg #{msg_id}");
    }

    // 5d. Verify hydrated `context_refs[]` in /api/operator/chat, /api/snapshot, /api/mail, /api/peer, and mail::inbox
    let (_, chat_b) = http_bytes(
        &format!(
            "GET /api/operator/chat?peer=claude HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let chat_v: serde_json::Value = serde_json::from_slice(&chat_b).unwrap();
    let chat_m = chat_v["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"].as_i64() == Some(msg_id))
        .unwrap();
    assert_eq!(chat_m["context_refs"].as_array().unwrap().len(), 3);

    let (_, snap_b) = http_bytes(
        &format!(
            "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let snap_v: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    let snap_m = snap_v["mail"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"].as_i64() == Some(msg_id))
        .unwrap();
    assert_eq!(snap_m["context_refs"].as_array().unwrap().len(), 3);

    let (_, mail_b) = http_bytes(
        &format!(
            "GET /api/mail?id={msg_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let mail_v: serde_json::Value = serde_json::from_slice(&mail_b).unwrap();
    assert_eq!(mail_v["context_refs"].as_array().unwrap().len(), 3);

    let (_, peer_b) = http_bytes(
        &format!(
            "GET /api/peer?id=claude HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let peer_v: serde_json::Value = serde_json::from_slice(&peer_b).unwrap();
    let peer_m = peer_v["mail"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"].as_i64() == Some(msg_id))
        .unwrap();
    assert_eq!(peer_m["context_refs"].as_array().unwrap().len(), 3);

    // Send TWO identical broadcasts (`to: "all"`) in the same second with different `client_id`s
    // -> each broadcast's multi-peer fan-out dedupes to 1 row via `send_group_id`, AND BOTH
    // separate sends survive in `discussion[]` and `GET /api/operator/chat?peer=all` (Review #109 I2)!
    for cid in ["bcast-same-sec-1", "bcast-same-sec-2"] {
        let bcast = serde_json::json!({
            "client_id": cid,
            "to": "all",
            "body": "Heads up team on this item",
            "context_refs": [{ "kind": "item", "id": main_item_id.to_string() }]
        })
        .to_string();
        let (bc_h, _) = http_bytes(
            &format!(
                "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
                addr.port(),
                addr.port(),
                keys.operator_token,
                bcast.len()
            ),
            bcast.as_bytes(),
        );
        assert!(bc_h.starts_with("HTTP/1.1 200 OK"), "{cid}: {bc_h}");
    }

    // Coordinator contextual reply via CLI `--reply-to <msg_id>` (Review #109 I4):
    // explicitly inherits `context_refs` + `thread_id` + `item_id` and shows in Item & Review discussions!
    let bin = bin_path();
    let reply_out = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "mail",
            "send",
            "--from",
            "claude",
            "--to",
            "operator",
            "--kind",
            "chat",
            "--reply-to",
            &msg_id.to_string(),
            "--subject",
            "Re: review and screenshot",
            "--body",
            "Checked both the review and screenshot, looks solid!",
            "--no-nudge",
        ])
        .output()
        .unwrap();
    assert!(
        reply_out.status.success(),
        "mail send --reply-to failed: stderr={}",
        String::from_utf8_lossy(&reply_out.stderr)
    );
    let reply_v: serde_json::Value = serde_json::from_slice(&reply_out.stdout).unwrap();
    let reply_msg_id = reply_v["messages"][0]["id"].as_i64().unwrap();
    assert_eq!(reply_v["messages"][0]["thread_id"], "op-claude");
    assert_eq!(reply_v["messages"][0]["item_id"], main_item_id);
    assert_eq!(reply_v["messages"][0]["context_refs"].as_array().unwrap().len(), 3);

    // CLI `peerswarm mail read` displays structured `Context:` header cleanly (Review #110 N1)
    let read_out = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "mail",
            "read",
            &reply_msg_id.to_string(),
        ])
        .output()
        .unwrap();
    assert!(read_out.status.success());
    let read_stdout = String::from_utf8_lossy(&read_out.stdout);
    assert!(
        read_stdout.contains(&format!(
            "Context: Item #{main_item_id} [review] | Review #{rev_id} [approved] | Artifact {art_rel}"
        )),
        "expected structured Context header in `mail read` output:\n{read_stdout}"
    );

    // 6. Rich on-demand item detail (`GET /api/item?id=<id>`)
    let (it_h, it_b) = http_bytes(
        &format!(
            "GET /api/item?id={main_item_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(it_h.starts_with("HTTP/1.1 200 OK"), "{it_h}");
    let it_v: serde_json::Value = serde_json::from_slice(&it_b).unwrap();
    // Backward-compatible top-level WorkItem fields
    assert_eq!(it_v["id"], main_item_id);
    assert_eq!(it_v["title"], "Contextual chat and item detail");
    assert_eq!(it_v["body"], "Full detailed specification body for item detail page.");
    assert_eq!(it_v["status"], "review");
    assert_eq!(it_v["gh_issue_number"], 42);
    assert_eq!(it_v["gh_pr_number"], 99);
    // Enriched item metadata + deps
    assert_eq!(it_v["item"]["parent_title"], "Parent epic");
    assert_eq!(it_v["item"]["milestone_title"], "M-Context");
    assert_eq!(it_v["item"]["blocked_by"], serde_json::json!([blocker_id]));
    assert_eq!(it_v["item"]["blocks"], serde_json::json!([blocked_id]));
    // Associated comments, reviews, merges, retry-enriched jobs, artifacts, events
    assert_eq!(it_v["comments"].as_array().unwrap().len(), 1);
    assert_eq!(it_v["reviews"].as_array().unwrap().len(), 1);
    assert_eq!(it_v["reviews"][0]["id"], rev_id);
    assert_eq!(it_v["merges"].as_array().unwrap().len(), 1);
    assert_eq!(it_v["merges"][0]["id"], mg_id);
    assert_eq!(it_v["artifacts"].as_array().unwrap().len(), 1);
    assert_eq!(it_v["artifacts"][0]["id"], art_id);
    assert!(!it_v["events"].as_array().unwrap().is_empty());
    let it_jobs = it_v["jobs"].as_array().unwrap();
    assert_eq!(it_jobs.len(), 2);
    let j1_v = it_jobs.iter().find(|j| j["id"].as_i64() == Some(job1_id)).unwrap();
    assert_eq!(j1_v["effective_state"], "retried");
    assert_eq!(j1_v["superseded_by_job_id"], job2_id);
    assert_eq!(j1_v["latest_job_id"], job2_id);
    assert_eq!(j1_v["latest_job_status"], "succeeded");
    // Unified chronological `discussion`:
    // 1 board comment + 1 operator chat + 2 distinct op-all broadcasts + 1 coordinator --reply-to = 5!
    let disc = it_v["discussion"].as_array().unwrap();
    assert_eq!(
        disc.len(),
        5,
        "expected 1 comment + 1 op chat + 2 distinct broadcasts + 1 coordinator reply, got: {disc:?}"
    );
    let comment_entry = disc.iter().find(|d| d["origin"] == "comment").unwrap();
    assert_eq!(comment_entry["actor"], "claude");
    assert_eq!(comment_entry["comment_id"], comment_entry["id"]);
    assert!(comment_entry.get("message_id").is_none());
    let chat_entry = disc.iter().find(|d| d["origin"] == "chat" && d["id"].as_i64() == Some(msg_id)).unwrap();
    assert_eq!(chat_entry["actor"], "operator");
    assert_eq!(chat_entry["message_id"], msg_id);
    assert!(chat_entry.get("comment_id").is_none());
    assert_eq!(chat_entry["thread"], "op-claude");
    assert_eq!(chat_entry["attachments"][0]["id"], att_id);
    assert_eq!(chat_entry["context_refs"].as_array().unwrap().len(), 3);
    let reply_entry = disc.iter().find(|d| d["origin"] == "chat" && d["id"].as_i64() == Some(reply_msg_id)).unwrap();
    assert_eq!(reply_entry["actor"], "claude");
    assert_eq!(reply_entry["message_id"], reply_msg_id);
    let bcast_entries: Vec<_> = disc
        .iter()
        .filter(|d| d["origin"] == "chat" && d["thread"] == "op-all")
        .collect();
    assert_eq!(
        bcast_entries.len(),
        2,
        "both identical same-second op-all broadcasts with distinct send_group_id must appear"
    );
    assert!(bcast_entries.iter().all(|e| e["to"] == "all"));

    // Verify `GET /api/operator/chat?peer=all` also keeps both identical same-second broadcasts!
    let (_, all_chat_b) = http_bytes(
        &format!(
            "GET /api/operator/chat?peer=all HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    let all_chat_v: serde_json::Value = serde_json::from_slice(&all_chat_b).unwrap();
    assert_eq!(
        all_chat_v["messages"].as_array().unwrap().len(),
        2,
        "op-all chat history must preserve both distinct sends"
    );

    // Verify ZERO duplicate rows were inserted into item_comments (pure view!)
    {
        let conn = open_workspace_db(&ws).unwrap();
        assert_eq!(pm::list_comments(&conn, main_item_id).unwrap().len(), 1);
        let inbox = mail::inbox(&conn, "claude", true, 10).unwrap();
        let m = inbox.iter().find(|m| m.id == msg_id).unwrap();
        assert_eq!(m.context_refs.len(), 3);
    }

    // 7. On-demand entity discussion (`GET /api/context/discussion?kind=review&id=...` & artifact forms)
    let (rd_h, rd_b) = http_bytes(
        &format!(
            "GET /api/context/discussion?kind=review&id={rev_id} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(rd_h.starts_with("HTTP/1.1 200 OK"), "{rd_h}");
    let rd_v: serde_json::Value = serde_json::from_slice(&rd_b).unwrap();
    assert_eq!(rd_v["ref"]["kind"], "review");
    assert_eq!(rd_v["ref"]["id"], rev_id.to_string());
    // Both original operator message AND coordinator --reply-to reply appear in review discussion!
    assert_eq!(rd_v["messages"].as_array().unwrap().len(), 2);
    assert_eq!(rd_v["messages"][0]["id"], msg_id);
    assert_eq!(rd_v["messages"][1]["id"], reply_msg_id);

    // Query artifact discussion by BOTH numeric ID and rel_path -> identical result!
    for qid in [art_id.to_string(), art_rel.clone()] {
        let (ad_h, ad_b) = http_bytes(
            &format!(
                "GET /api/context/discussion?kind=artifact&id={qid} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
                addr.port(),
                keys.operator_token
            ),
            &[],
        );
        assert!(ad_h.starts_with("HTTP/1.1 200 OK"), "qid={qid}: {ad_h}");
        let ad_v: serde_json::Value = serde_json::from_slice(&ad_b).unwrap();
        assert_eq!(ad_v["ref"]["id"], art_rel);
        assert_eq!(ad_v["messages"].as_array().unwrap().len(), 2);
        assert_eq!(ad_v["messages"][0]["id"], msg_id);
    }

    // 7b. Verify `link:<id>` AND unregistered viewable `work/data/...` artifact refs over HTTP (Review #109 I3)
    let link_key = {
        let mut conn = open_workspace_db(&ws).unwrap();
        let la = artifact::link_artifact(
            &mut conn,
            "https://example.com/demo",
            "Demo Link",
            "Demo summary",
            None,
            None,
            "ui-increment",
            Some(main_item_id),
            Some("claude"),
        )
        .unwrap();
        la.rel_path
    };
    let unreg_rel = "data/2026/11/30/unregistered-adhoc.md";
    std::fs::create_dir_all(ws.work_dir.join("data/2026/11/30")).unwrap();
    std::fs::write(ws.work_dir.join(unreg_rel), "# Unregistered adhoc note\n").unwrap();

    let extra_ctx_payload = serde_json::json!({
        "to": "claude",
        "body": "Checking link artifact and unregistered report",
        "context_refs": [
            { "kind": "artifact", "id": link_key },
            { "kind": "artifact", "id": unreg_rel }
        ]
    })
    .to_string();
    let (ex_h, ex_b) = http_bytes(
        &format!(
            "POST /api/operator/chat HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            extra_ctx_payload.len()
        ),
        extra_ctx_payload.as_bytes(),
    );
    assert!(ex_h.starts_with("HTTP/1.1 200 OK"), "link+unreg artifact ref failed: {ex_h}");
    let ex_msg_id = serde_json::from_slice::<serde_json::Value>(&ex_b).unwrap()["messages"][0]["id"]
        .as_i64()
        .unwrap();
    for qid in [link_key.as_str(), unreg_rel] {
        let (h, b) = http_bytes(
            &format!(
                "GET /api/context/discussion?kind=artifact&id={qid} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
                addr.port(),
                keys.operator_token
            ),
            &[],
        );
        assert!(h.starts_with("HTTP/1.1 200 OK"), "discussion qid={qid}: {h}");
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["ref"]["id"], qid);
        assert_eq!(v["messages"][0]["id"], ex_msg_id);
    }

    // Traversal artifact ref -> 400
    let (trav_h, _) = http_bytes(
        &format!(
            "GET /api/context/discussion?kind=artifact&id=../secrets/key HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(trav_h.starts_with("HTTP/1.1 400 Bad Request"), "{trav_h}");

    // Bad kind -> 400; missing entity -> 404
    let (bad_k_h, _) = http_bytes(
        &format!(
            "GET /api/context/discussion?kind=bogus&id=1 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(bad_k_h.starts_with("HTTP/1.1 400 Bad Request"), "{bad_k_h}");
    let (miss_h, _) = http_bytes(
        &format!(
            "GET /api/context/discussion?kind=review&id=999999 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(miss_h.starts_with("HTTP/1.1 404 Not Found"), "{miss_h}");

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_budget_refresh_guarded_fake_cli() {
    use peerswarm::{accounts, usage};
    use usage::BudgetRefreshOutcome::*;
    use sha2::{Digest, Sha256};
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let mut scratch = tmux::ScopedTestTmuxSocket::new().unwrap();
    scratch.preflight_start_scratch_server("budget-refresh-sentinel").unwrap();
    let (session, window) = ws.tmux_session_for("codex");
    scratch.track_session(&session);
    let script = root.join("fake-status.sh");
    std::fs::write(&script, r#"#!/bin/bash
n=0
prompt() { printf '› \nGPT-6.2-Sol high · /tmp/fixture · Context 99%% left · weekly 67%% left · 0 out · Main [default]\n'; }
printf 'You have reached your weekly limit.\n'
prompt
while IFS= read -r line; do
    if [[ "$line" == /status ]]; then
        n=$((n+1))
        if [[ "$n" == 1 ]]; then
            printf 'Account: fixture\nWeekly limit: 79%% left\n'
        else
            printf 'No new usage data available\n'
        fi
    fi
    prompt
done
"#).unwrap();
    let mut launch = Command::new("tmux");
    launch.arg("-S").arg(scratch.socket_path()).args(["new-session", "-d", "-s", &session]);
    if let Some(window) = &window { launch.args(["-n", window]); }
    assert!(launch.arg(format!("bash {}", script.display())).status().unwrap().success());
    thread::sleep(Duration::from_millis(300));
    let target = ws.tmux_target_for("codex");
    let input = |keys: &[&str]| {
        assert!(Command::new("tmux").arg("-S").arg(scratch.socket_path())
            .args(["send-keys", "-t", &target]).args(keys).status().unwrap().success());
        thread::sleep(Duration::from_millis(100));
    };
    let account = accounts::active_account_id(&conn, "codex").unwrap();
    usage::set_account_quota(&conn, "codex", &account, Some(67.0), None, None).unwrap();
    let lock_dir = ws.state_dir.join("work/peer-input-locks");
    std::fs::create_dir_all(&lock_dir).unwrap();
    let lease = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .open(lock_dir.join(format!("{:x}.lock", Sha256::digest(b"codex")))).unwrap();
    lease.try_lock().unwrap();
    assert!(matches!(usage::refresh_peer_budget(&ws, &conn, "codex").unwrap(), AlreadyRunning));
    assert!(!tmux::maybe_nudge_peer(&ws, &conn, "codex", Some("unexpected"), false).unwrap().nudged);
    drop(lease);
    input(&["-l", "unsent draft"]);
    assert!(matches!(usage::refresh_peer_budget(&ws, &conn, "codex").unwrap(), Busy));
    input(&["C-u"]);
    let observed = match usage::refresh_peer_budget(&ws, &conn, "codex").unwrap() {
        Refreshed { account_id, observed_at, reading, exhausted } => {
            assert_eq!(account_id, account);
            assert_eq!(reading.weekly_remaining_pct, Some(79.0));
            assert!(!exhausted);
            observed_at
        }
        other => panic!("expected fresh reading, got {other:?}"),
    };
    assert!(matches!(usage::refresh_peer_budget(&ws, &conn, "codex").unwrap(), RateLimited { retry_after_secs: 1..=30 }));
    peerswarm::db::delete_meta(&conn, "budget.refresh.codex").unwrap();
    assert!(matches!(usage::refresh_peer_budget(&ws, &conn, "codex").unwrap(), NoReading));
    let current = accounts::list_accounts(&conn, Some("codex")).unwrap().into_iter().find(|a| a.is_active).unwrap();
    assert_eq!(current.last_checked_at.as_deref(), Some(observed.as_str()));
    assert_eq!(current.weekly_remaining_pct, Some(79.0));
    assert_eq!(current.source.as_deref(), Some("usage_cmd"));
}

// Isolated read-only GH intake: no collector, no resource/job/tmux startup, no GH calls.
// All writes go to a unique fixture DB and proposal mail is local to that fixture.
#[test]
fn test_github_intake_isolated_http_and_cached_cli() {
    use peerswarm::{github_intake, push, server};
    use serde_json::{json, Value};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();
    let mut ws=Workspace::discover(Some(&root)).unwrap();
    let fixture_root=root.canonicalize().unwrap();
    assert_eq!(ws.db_path,fixture_root.join("peerswarm.state/work/peerswarm.db"),"refusing non-fixture database");
    assert_eq!(ws.state_dir,fixture_root.join("peerswarm.state"),"refusing non-fixture state");
    ws.config.peers.clear(); // No real peer health probes or nudges.
    ws.config.health.auto_nudge_on_mail=false;
    ws.config.github.watch_repos.clear(); // No remote fetch, even if miscalled.
    ws.config.github.intake_owner_ids=vec![42];
    let keys=push::ensure_operator_keys(&ws).unwrap();
    let conn=open_workspace_db(&ws).unwrap();
    for (id,kind,author_id,role) in [(1,"comment",42,"owner"),(2,"comment",17,"contributor"),(3,"issue",42,"owner"),(4,"pr",42,"owner")]{
        conn.execute("INSERT INTO gh_intake(id,repo,feed,remote_id,number,kind,author_login,author_id,author_role,title,body,url,state,created_at,updated_at,observed_at,revision)
         VALUES(?1,'demo/project','comments',?2,12,?3,'fixture',?4,?5,'Fixture','ordinary external text','https://github.com/demo/project/issues/12',NULL,'2026-11-30T00:00:00.000Z','2026-11-30T00:00:00.000Z','2026-11-30T00:00:00.000Z','rev-1')",
         rusqlite::params![id,format!("id:{id}"),kind,author_id,role]).unwrap();
    }
    // Use the isolated listener only, no background workers.
    let launch=|enabled:bool|{
        let listener=TcpListener::bind("127.0.0.1:0").unwrap();
        let addr=listener.local_addr().unwrap();
        let stop=Arc::new(AtomicBool::new(false));
        let stop_bg=Arc::clone(&stop);
        let mut w=ws.clone();w.config.github.intake_enabled=enabled;
        let handle=thread::spawn(move||server::serve_listener(listener,w,stop_bg,Arc::new(AtomicU64::new(1))).unwrap());
        (addr,stop,handle)
    };
    let request_raw=|addr:std::net::SocketAddr, method:&str,path:&str, auth:bool, body:Option<Value>, extra:&str|->(u16,Value){
        let mut stream=TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let token=if auth{format!("X-Operator-Token: {}\r\n",keys.operator_token)}else{String::new()};
        let body=body.map(|v|v.to_string()).unwrap_or_default();
        write!(stream,"{method} {path} HTTP/1.1\r\nHost: {addr}\r\nOrigin: http://{addr}\r\n{token}{extra}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        let mut response=Vec::new();stream.read_to_end(&mut response).unwrap();
        let end=response.windows(4).position(|w|w==b"\r\n\r\n").unwrap();
        let head=std::str::from_utf8(&response[..end]).unwrap();
        let status=head.split_whitespace().nth(1).unwrap().parse().unwrap();
        let parsed=serde_json::from_slice(&response[end+4..]).unwrap_or(Value::Null);
        (status,parsed)
    };

    let request=|addr,method:&str,path:&str,auth,body|request_raw(addr,method,path,auth,body,"");
    let (addr,stop,handle)=launch(false);
    let budget_refresh = "/api/operator/budget-refresh";
    assert_eq!(request(addr,"POST",budget_refresh,false,Some(json!({"peer_id":"codex"}))).0,401);
    assert_eq!(request(addr,"POST",budget_refresh,true,Some(json!({}))).0,400);
    let (status, payload) = request(addr,"POST",budget_refresh,true,Some(json!({"peer_id":"codex"})));
    assert_eq!(status,404);
    assert_eq!(payload["code"],"unknown_peer");
    assert_eq!(request(addr,"GET","/api/github-intake",true,None).0,404);
    assert_eq!(request(addr,"GET","/api/github-intake/threads",true,None).0,404);
    assert_eq!(request(addr,"GET","/api/github-intake/thread?repo=demo%2Fproject&number=12",true,None).0,404);
    assert_eq!(request(addr,"POST","/api/operator/github-intake/thread-seen",true,
        Some(json!({"repo":"demo/project","number":12,"through":0}))).0,404);
    assert_eq!(request(addr,"POST","/api/operator/github-intake/clear",true,Some(json!({"through":0}))).0,404);
    assert_eq!(request(addr,"POST","/api/operator/github-intake/work-item",true,Some(json!({"repo":"demo/project","number":12,"through":1,"action":"create","title":"Fixture"}))).0,404);
    let (status,snap)=request(addr,"GET","/api/snapshot",true,None);
    assert_eq!(status,200);
    assert!(snap["capabilities"].as_array().unwrap().iter().any(|v|v=="budget.refresh"));
    assert!(snap["github_intake"].is_null());
    assert!(!snap["capabilities"].as_array().unwrap().iter().any(|v|v=="github.intake"));
    stop.store(true,Ordering::Relaxed);handle.join().unwrap();

    let (addr,stop,handle)=launch(true);
    assert_eq!(request(addr,"GET","/api/github-intake",false,None).0,401);
    let (status,list)=request(addr,"GET","/api/github-intake?role=&unread=1&limit=4",true,None);
    assert_eq!(status,200);
    assert_eq!(list["entries"].as_array().unwrap().len(),4);
    assert_eq!(list["more"],false);
    assert_eq!(request(addr,"GET","/api/github-intake/entry?id=999999",true,None).0,404);
    let (_,detail)=request(addr,"GET","/api/github-intake/entry?id=1",true,None);
    assert_eq!(detail["entry"]["body"],"ordinary external text");
    assert_eq!(detail["can_propose"],true);
    let threads="/api/github-intake/threads";
    assert_eq!(request(addr,"GET",threads,false,None).0,401);
    assert_eq!(request(addr,"GET","/api/github-intake/thread?repo=demo%2Fproject&number=12",false,None).0,401);
    assert_eq!(request(addr,"GET","/api/github-intake/threads?sort=unknown",true,None).0,400);
    assert_eq!(request(addr,"GET","/api/github-intake/threads?sort=",true,None).0,200);
    assert_eq!(request(addr,"GET","/api/github-intake/thread?repo=demo%2Fproject&number=0",true,None).0,400);
    assert_eq!(request(addr,"GET","/api/github-intake/thread?repo=demo%2Fproject&number=999",true,None).0,404);
    let (status,groups)=request(addr,"GET",threads,true,None);
    assert_eq!(status,200);
    assert_eq!(groups["threads"].as_array().unwrap().len(),1);
    assert_eq!(groups["threads"][0]["unread_count"],4);
    // The canonical parent has unknown lifecycle, but is a PR. Filters apply
    // before paging and do not mutate read state or the Now badge.
    for (query, expected) in [
        ("activity=new&state=all&kind=pr&repo=DEMO%2FPROJECT",1),
        ("activity=all&state=open",1), ("activity=all&state=closed",0),
        ("activity=seen",0), ("activity=all&kind=issue",0), ("activity=all&repo=other%2Frepo",0),
        ("activity=new&unread=false",1),
    ] {
        let (status, filtered)=request(addr,"GET",&format!("{threads}?{query}"),true,None);
        assert_eq!(status,200,"{query}");
        assert_eq!(filtered["threads"].as_array().unwrap().len(),expected,"{query}");
        assert_eq!(filtered["total"], expected, "{query}");
        assert_eq!(filtered["repositories"],json!(["demo/project"]));
    }
    for query in ["activity=bad","state=bad","kind=bad","repo=bad","now=bad"] {
        assert_eq!(request(addr,"GET",&format!("{threads}?{query}"),true,None).0,400);
    }
    let (status,thread)=request(addr,"GET","/api/github-intake/thread?repo=demo%2Fproject&number=12",true,None);
    assert_eq!(status,200);
    assert_eq!(thread["entries"].as_array().unwrap().len(),4);
    let through=thread["through"].as_i64().unwrap();
    let (_,snapshot)=request(addr,"GET","/api/snapshot",true,None);
    assert_eq!(snapshot["github_intake"]["unread"],1);
    assert_eq!(snapshot["github_intake"]["others_unread"],1);
    assert_eq!(snapshot["github_intake"]["mine_only_unread"],0);
    let (_,now_others)=request(addr,"GET","/api/github-intake/threads?now=others",true,None);
    assert_eq!(now_others["total"],1);
    let (_,now_mine)=request(addr,"GET","/api/github-intake/threads?now=mine_only",true,None);
    assert_eq!(now_mine["total"],0);
    assert!(snapshot["capabilities"].as_array().unwrap().iter().any(|x|x=="github.intake.threads"));
    assert!(snapshot["capabilities"].as_array().unwrap().iter().any(|x|x=="github.intake.filters"));
    let clear="/api/operator/github-intake/clear";
    let seen="/api/operator/github-intake/thread-seen";
    assert_eq!(request(addr,"POST",seen,false,Some(json!({"repo":"demo/project","number":12,"through":through}))).0,401);
    assert_eq!(request(addr,"POST",seen,true,Some(json!({"repo":"demo/project","number":0,"through":through}))).0,400);
    assert_eq!(request(addr,"POST",seen,true,Some(json!({"repo":"demo/project","number":999,"through":through}))).0,404);
    assert_eq!(request(addr,"POST",seen,true,Some(json!({"repo":"demo/project","number":12,"through":through+1}))).0,400);
    assert_eq!(request(addr,"POST",clear,true,Some(json!({"through":-1}))).0,400);
    assert_eq!(request(addr,"POST",clear,true,Some(json!({"through":through+1}))).0,400);
    assert_eq!(request(addr,"POST",clear,false,Some(json!({"through":through}))).0,401);
    assert_eq!(request(addr,"POST",clear,true,Some(json!({"through":through}))).0,200);
    let (_,snapshot)=request(addr,"GET","/api/snapshot",true,None);
    assert_eq!(snapshot["github_intake"]["unread"],0);
    assert_eq!(request(addr,"GET","/api/github-intake/threads?now=all",true,None).1["total"],0);
    let (_,groups)=request(addr,"GET",threads,true,None);
    assert_eq!(groups["threads"][0]["unread_count"],4);
    let read="/api/operator/github-intake/read";
    let propose="/api/operator/github-intake/propose";
    assert_eq!(request(addr,"POST",propose,false,Some(json!({"id":1,"revision":"rev-1"}))).0,401);
    // Standard dashboard origin guard on a routine cross-site request (fixture only).
    assert_eq!(request_raw(addr,"POST",propose,true,Some(json!({"id":1,"revision":"rev-1"})),"Sec-Fetch-Site: cross-site\r\n").0,403);

    assert_eq!(request(addr,"POST",read,true,Some(json!({"id":999999,"revision":"rev-1"}))).0,404);
    assert_eq!(request(addr,"POST",read,true,Some(json!({"id":1,"revision":"old"}))).0,409);
    assert_eq!(request(addr,"POST",propose,true,Some(json!({"id":999999,"revision":"rev-1"}))).0,404);
    assert_eq!(request(addr,"POST",propose,true,Some(json!({"id":1,"revision":"old"}))).0,409);
    for id in [2,3,4] {
        assert_eq!(request(addr,"POST",propose,true,Some(json!({"id":id,"revision":"rev-1"}))).0,403);
    }
    assert_eq!(request(addr,"POST",read,true,Some(json!({"id":1,"revision":"rev-1"}))).0,200);
    let (status,proposal)=request(addr,"POST",propose,true,Some(json!({"id":1,"revision":"rev-1"})));
    assert_eq!(status,200);
    assert_eq!(proposal["status"],"requested");
    let pid=proposal["proposal_id"].as_i64().unwrap();
    let (_,again)=request(addr,"POST",propose,true,Some(json!({"id":1,"revision":"rev-1"})));
    assert_eq!(again["proposal_id"],pid);
    let messages:Vec<String>=conn.prepare("SELECT body FROM messages WHERE client_id=?1").unwrap()
        .query_map(rusqlite::params![format!("gh-intake-proposal-{pid}")],|r|r.get(0)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert_eq!(messages.len(),1);
    assert!(messages[0].contains(&format!("peerswarm gh intake-proposal {pid}")));
    assert!(!messages[0].contains("ordinary external text"));
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM items",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM merges",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    assert_eq!(github_intake::proposal(&conn,pid).unwrap().unwrap().source.body,"ordinary external text");
    // Explicit local work-item actions use the same authenticated, origin-checked POST boundary.
    let work_path = "/api/operator/github-intake/work-item";
    let draft = json!({"repo":"demo/project","number":12,"through":through,"action":"create",
        "title":"Operator fixture task","body":"Local instruction","kind":"feature","priority":"p1"});
    assert_eq!(request(addr,"POST",work_path,false,Some(draft.clone())).0,401);
    assert_eq!(request_raw(addr,"POST",work_path,true,Some(draft.clone()),"Sec-Fetch-Site: cross-site\r\n").0,403);
    let mut stale = draft.clone(); stale["through"] = json!(through+1);
    assert_eq!(request(addr,"POST",work_path,true,Some(stale)).0,409);
    let (status,created)=request(addr,"POST",work_path,true,Some(draft.clone()));
    assert_eq!(status,200,"{created}");
    assert_eq!(created["created"],true);
    let wid=created["work_item"]["id"].as_i64().unwrap();
    let (_,retry)=request(addr,"POST",work_path,true,Some(draft));
    assert_eq!(retry["work_item"]["id"],wid);
    assert_eq!(retry["created"],false);
    let (_,detail)=request(addr,"GET","/api/github-intake/thread?repo=demo%2Fproject&number=12",true,None);
    assert_eq!(detail["work_item"]["id"],wid);
    assert_eq!(detail["thread"]["work_item_id"],wid);
    assert_eq!(detail["thread"]["unread_count"],3);
    let item=peerswarm::pm::get_item(&conn,wid).unwrap();
    assert!(item.body.contains("https://github.com/demo/project/pull/12"));
    assert!(!item.body.contains("ordinary external text"));
    assert!(github_intake::is_intake_local_item(&conn,wid).unwrap());
    assert!(item.gh_issue_number.is_none() && item.gh_pr_number.is_none());

    assert_eq!(request(addr,"POST",seen,true,Some(json!({"repo":"demo/project","number":12,"through":through}))).0,200);
    let (_,groups)=request(addr,"GET",threads,true,None);
    assert!(groups["threads"].as_array().unwrap().is_empty());
    stop.store(true,Ordering::Relaxed);handle.join().unwrap();

    let cli=Command::new(bin_path()).current_dir(&root)
        .env_remove("PEERSWARM_STATE_DIR").env_remove("PEERSWARM_ROOT").env_remove("PEERSWARM_PEER")
        .arg("--root").arg(&root).arg("--json")
        .args(["gh","intake-proposal",&pid.to_string()]).output().unwrap();
    assert!(cli.status.success(),"cached CLI failed: {}",String::from_utf8_lossy(&cli.stderr));
    let frozen:Value=serde_json::from_slice(&cli.stdout).unwrap();
    assert_eq!(frozen["source"]["body"],"ordinary external text");
}

#[test]
fn test_council_36_worker_scratch_caches_allows_isolated_roots_and_preserves_fail_closed() {
    let (_tmp, repo) = setup_temp_repo();
    let state = repo.join("peerswarm.state");
    std::fs::create_dir_all(state.join("work")).unwrap();
    std::fs::write(
        state.join("host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"raptor\"\n",
    )
    .unwrap();

    // Seed a synced task worktree under `<worker_state_dir>/peers/claude/tasks/t1/j1`
    let synced_wt = state.join("peers/claude/tasks/t1/j1");
    std::fs::create_dir_all(&synced_wt).unwrap();
    std::fs::copy(repo.join("peerswarm.toml"), synced_wt.join("peerswarm.toml")).unwrap();

    // Seed a scratch locks state dir AND an isolated scratch repo root inside `<worker_state_dir>/caches/`
    let scratch_locks = state.join("caches/builds/task1/tmp/locks");
    std::fs::create_dir_all(&scratch_locks).unwrap();
    let scratch_root = state.join("caches/builds/task1/tmp/root");
    std::fs::create_dir_all(&scratch_root).unwrap();
    std::fs::copy(repo.join("peerswarm.toml"), scratch_root.join("peerswarm.toml")).unwrap();

    let bin = bin_path();
    let clean_cmd = |cwd: &Path| {
        let mut c = Command::new(&bin);
        c.current_dir(cwd)
            .env_remove("PEERSWARM_ROOT")
            .env_remove("PEERSWARM_STATE_DIR")
            .env_remove("PEERSWARM_HOST_ROLE")
            .env_remove("PEERSWARM_REMOTE_HOST")
            .env_remove("PEERSWARM_REMOTE_FENCE_ID")
            .env_remove("PEERSWARM_LOCKS_HELD")
            .env_remove("PEERSWARM_PARENT_LEASE")
            .env_remove("PEERSWARM_PARENT_UNIT");
        c
    };

    // (a1) `PEERSWARM_STATE_DIR=<worker_state_dir>/caches/builds/task1/tmp/locks` from synced worktree CWD SUCCEEDS!
    let ok_env_state = clean_cmd(&synced_wt)
        .env("PEERSWARM_STATE_DIR", &scratch_locks)
        .args(["resource", "exec", "--locks", "gpu0", "--", "true"])
        .output()
        .unwrap();
    assert!(
        ok_env_state.status.success(),
        "scratch PEERSWARM_STATE_DIR under worker caches/ must succeed: rc={:?} stderr={}",
        ok_env_state.status.code(),
        String::from_utf8_lossy(&ok_env_state.stderr)
    );
    assert!(scratch_locks.join("work/peerswarm.db").is_file());
    assert!(
        !state.join("work/peerswarm.db").exists(),
        "worker real DB must never be created by scratch run"
    );

    // (a2) `--root <worker_state_dir>/caches/builds/task1/tmp/root` SUCCEEDS!
    let ok_root = clean_cmd(&synced_wt)
        .arg("--root")
        .arg(&scratch_root)
        .args(["resource", "exec", "--locks", "gpu0", "--", "true"])
        .output()
        .unwrap();
    assert!(
        ok_root.status.success(),
        "isolated --root under worker caches/ must succeed: rc={:?} stderr={}",
        ok_root.status.code(),
        String::from_utf8_lossy(&ok_root.stderr)
    );
    assert!(scratch_root.join("peerswarm.state/work/peerswarm.db").is_file());

    // (b) Opening `<worker_state_dir>/work/peerswarm.db` directly is STILL REFUSED!
    let err_real_db = peerswarm::db::open_db(&state.join("work/peerswarm.db"));
    assert!(
        err_real_db.is_err(),
        "opening real worker DB must still fail closed"
    );
    assert!(!state.join("work/peerswarm.db").exists());

    // (c) Path traversal `caches/../work` via BOTH open_db AND PEERSWARM_STATE_DIR is STILL REFUSED!
    assert!(
        peerswarm::db::open_db(&state.join("caches/../work/peerswarm.db")).is_err(),
        "caches/../work/peerswarm.db traversal must fail closed"
    );
    let trav_cmd = clean_cmd(&repo)
        .env("PEERSWARM_STATE_DIR", state.join("caches/../work"))
        .args(["resource", "exec", "--locks", "gpu0", "--", "true"])
        .output()
        .unwrap();
    assert!(
        !trav_cmd.status.success(),
        "PEERSWARM_STATE_DIR=caches/../work must still be refused as worker!"
    );

    // (d) Running directly from synced worktree `<worker_state_dir>/peers/claude/tasks/t1/j1`
    //     WITHOUT a scratch `caches/` state dir is STILL REFUSED as a worker!
    let worker_wt_cmd = clean_cmd(&synced_wt)
        .args(["resource", "exec", "--locks", "gpu0", "--", "true"])
        .output()
        .unwrap();
    assert!(
        !worker_wt_cmd.status.success(),
        "running from synced worktree under peers/ without scratch caches/ state dir must fail as worker!"
    );
    let wt_stderr = String::from_utf8_lossy(&worker_wt_cmd.stderr);
    assert!(
        wt_stderr.contains("worker"),
        "expected worker refusal message, got: {wt_stderr}"
    );
    assert!(!state.join("work/peerswarm.db").exists());
}

fn write_mock_colab_cli(mock_dir: &Path) -> PathBuf {
    std::fs::create_dir_all(mock_dir.join("remote")).unwrap();
    let state_file = mock_dir.join("server_state.json");
    let init_state = serde_json::json!({
        "balance_cu": 5000.0,
        "usage_rate": 0.0,
        "drop_per_usage_call": 0.0,
        "drop_on_stop": 0.0,
        "provision_hang_secs": 0.0,
        "sessions": {}
    });
    std::fs::write(&state_file, serde_json::to_string_pretty(&init_state).unwrap()).unwrap();

    let script_path = mock_dir.join("mock-colab");
    let script = format!(
        r#"#!/usr/bin/env python3
import fcntl, json, os, shutil, subprocess, sys, time
from pathlib import Path

MOCK_DIR = Path({mock_dir:?})
STATE_FILE = MOCK_DIR / "server_state.json"
LOCK_FILE = MOCK_DIR / "server_state.lock"
CALLS_LOG = MOCK_DIR / "calls.log"
REMOTE_DIR = MOCK_DIR / "remote"

def with_state(fn):
    with open(LOCK_FILE, "a+") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        st = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {{"balance_cu": 5000.0, "usage_rate": 0.0, "sessions": {{}}}}
        res = fn(st)
        STATE_FILE.write_text(json.dumps(st, indent=2))
        return res

def load_local_cfg(cfg_path):
    if cfg_path and Path(cfg_path).is_file():
        try:
            return json.loads(Path(cfg_path).read_text())
        except Exception:
            return {{}}
    return {{}}

def save_local_cfg(cfg_path, data):
    if not cfg_path:
        return
    p = Path(cfg_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, indent=2))

args = sys.argv[1:]
with open(CALLS_LOG, "a") as cl:
    cl.write(" ".join(args) + "\n")

cfg_path = None
i = 0
while i < len(args) and args[i].startswith("--"):
    if args[i] == "--config" and i + 1 < len(args):
        cfg_path = args[i + 1]
        i += 2
    else:
        i += 1

if i >= len(args):
    sys.exit(2)

sub = args[i]
rest = args[i + 1:]

if sub == "usage":
    def do_usage(st):
        st["usage_calls"] = int(st.get("usage_calls", 0)) + 1
        fail_after = st.get("fail_usage_after")
        if fail_after is not None and st["usage_calls"] > int(fail_after):
            return None
        drop = float(st.get("drop_per_usage_call", 0.0))
        if drop > 0.0 and len(st.get("sessions", {{}})) > 0:
            st["balance_cu"] = max(0.0, float(st["balance_cu"]) - drop)
        bal = float(st["balance_cu"])
        active = len(st.get("sessions", {{}}))
        rate = float(st.get("usage_rate", 11.20 if active > 0 else 0.0))
        return bal, rate, active
    res = with_state(do_usage)
    if res is None:
        print("[colab] Warning: failed to fetch compute-unit info: simulated outage", file=sys.stderr)
        sys.exit(1)
    bal, rate, active = res
    print(f"Current balance: {{bal:.2f}} compute units")
    print(f"Usage rate: {{rate:.2f}}/hr")
    print(f"Active assignments: {{active}}")
    sys.exit(0)

elif sub == "sessions":
    local_cfg = load_local_cfg(cfg_path)
    ep_to_local = {{v.get("endpoint"): k for k, v in local_cfg.items() if isinstance(v, dict) and v.get("endpoint")}}
    def do_list(st):
        st["sessions_calls"] = int(st.get("sessions_calls", 0)) + 1
        snap = dict(st.get("sessions", {{}}))
        # Optional race hook: on the 1st `sessions` call, inject a post-listing session into
        # server_state.json AND run an optional SQL hook script AFTER snapshotting the empty list!
        hook = st.get("race_hook_on_first_sessions")
        if hook and st["sessions_calls"] == 1:
            ep = hook["endpoint"]
            st.setdefault("sessions", {{}})[ep] = {{
                "name": hook["session_name"],
                "hardware": "G4",
                "shape": "STANDARD",
                "variant": "GPU",
                "default_visible_name": "?"
            }}
            st["race_hook_on_first_sessions"] = None
            return snap, hook
        return snap, None
    sessions, fired_hook = with_state(do_list)
    if fired_hook:
        import sqlite3
        c = sqlite3.connect(fired_hook["db_path"])
        c.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, pid, pid_start_ticks, started_at, finished_at, last_checked_at, exec_mode) VALUES ('raced', 'ur.service', 'colab', 'agy', '.', '[]', 'true', 'r.log', 'r.exit', 'failed', 99999999, 1, '2026-11-30T00:00:00Z', '2026-11-30T00:00:01Z', '2026-11-30T00:00:01Z', 'colab')"
        )
        jid = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute(
            "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, ended_at, teardown_verified) VALUES (?, ?, ?, ?, 'G4', 0, 10.0, 600, 'failed', '2026-11-30T00:00:00Z', '2026-11-30T00:00:01Z', 0)",
            (jid, fired_hook["session_name"], fired_hook["endpoint"], fired_hook["config_path"])
        )
        c.commit()
        c.close()
    if not sessions:
        print("[colab] No active sessions found on server.")
        sys.exit(0)
    for ep, info in sessions.items():
        if cfg_path is not None:
            name = ep_to_local.get(ep, "?")
        else:
            name = info.get("default_visible_name", "?")
        hw = info.get("hardware", "G4")
        shape = info.get("shape", "STANDARD")
        variant = info.get("variant", "GPU")
        print(f"[{{name}}] {{ep}} | Hardware: {{hw}} | Shape: {{shape}} | Variant: {{variant}}")
    sys.exit(0)

elif sub == "new":
    sess = "anon"
    gpu = "NONE"
    high_mem = False
    j = 0
    while j < len(rest):
        if rest[j] in ("-s", "--session") and j + 1 < len(rest):
            sess = rest[j + 1]
            j += 2
        elif rest[j] == "--gpu" and j + 1 < len(rest):
            gpu = rest[j + 1]
            j += 2
        elif rest[j] == "--high-mem":
            high_mem = True
            j += 1
        else:
            j += 1
    ep = f"m-s-{{sess}}"
    def do_new(st):
        vis = sess if bool(st.get("provision_visible_by_name", False)) else "?"
        st.setdefault("sessions", {{}})[ep] = {{
            "name": sess,
            "hardware": "CPU" if gpu == "NONE" else gpu,
            "shape": "HIGH_RAM" if high_mem else "STANDARD",
            "variant": "DEFAULT" if gpu == "NONE" else "GPU",
            "default_visible_name": vis
        }}
        return float(st.get("provision_hang_secs", 0.0)), bool(st.get("provision_skip_local_cfg", False))
    hang, skip_local_cfg = with_state(do_new)
    if not skip_local_cfg:
        local_cfg = load_local_cfg(cfg_path)
        local_cfg[sess] = {{"name": sess, "endpoint": ep, "accelerator": gpu}}
        save_local_cfg(cfg_path, local_cfg)
    if hang > 0.0:
        time.sleep(hang)
    print(f"[colab] Creating session '{{sess}}'...")
    print("[colab] Session READY.")
    sys.exit(0)

elif sub == "upload":
    up_hang = with_state(lambda st: float(st.get("upload_hang_secs", 0.0)))
    if up_hang > 0.0:
        time.sleep(up_hang)
    j = 0
    pos = []
    while j < len(rest):
        if rest[j] in ("-s", "--session") and j + 1 < len(rest):
            j += 2
        else:
            pos.append(rest[j])
            j += 1
    src, dst = pos[0], pos[1]
    rel = dst.lstrip("/")
    target = REMOTE_DIR / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, target)
    sys.exit(0)

elif sub == "download":
    fail_dl = with_state(lambda st: bool(st.get("fail_download", False)))
    if fail_dl:
        print("[colab] Error: simulated download failure", file=sys.stderr)
        sys.exit(1)
    j = 0
    pos = []
    while j < len(rest):
        if rest[j] in ("-s", "--session") and j + 1 < len(rest):
            j += 2
        else:
            pos.append(rest[j])
            j += 1
    src, dst = pos[0], pos[1]
    rel = src.lstrip("/")
    origin = REMOTE_DIR / rel
    Path(dst).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(origin, dst)
    sys.exit(0)

elif sub == "ssh":
    if "--" not in rest:
        sys.exit(2)
    idx = rest.index("--")
    cmd = rest[idx + 1:]
    env = os.environ.copy()
    env["MOCK_COLAB_REMOTE_DIR"] = str(REMOTE_DIR)
    rc = subprocess.call(cmd, env=env)
    sys.exit(rc)

elif sub == "stop":
    refuse = with_state(lambda st: bool(st.get("refuse_stop", False)))
    if refuse:
        print("[colab] Error: simulated stop failure (backend unavailable)", file=sys.stderr)
        sys.exit(1)
    sess = None
    j = 0
    while j < len(rest):
        if rest[j] in ("-s", "--session") and j + 1 < len(rest):
            sess = rest[j + 1]
            j += 2
        else:
            j += 1
    local_cfg = load_local_cfg(cfg_path)
    ep = None
    if sess and sess in local_cfg:
        ep = local_cfg[sess].get("endpoint")
        del local_cfg[sess]
        save_local_cfg(cfg_path, local_cfg)
    def do_stop(st):
        sessions = st.get("sessions", {{}})
        removed = False
        if ep and ep in sessions:
            del sessions[ep]
            removed = True
        drop = float(st.get("drop_on_stop", 0.0))
        if removed and drop > 0.0:
            st["balance_cu"] = max(0.0, float(st["balance_cu"]) - drop)
    with_state(do_stop)
    print(f"[colab] Stopping session '{{sess}}'...")
    print("[colab] Session terminated.")
    sys.exit(0)

sys.exit(1)
"#,
        mock_dir = mock_dir.display().to_string()
    );
    std::fs::write(&script_path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    // Companion mock `ssh` binary in `mock_dir/bin/ssh`: validates that `peerswarm colab _supervise`
    // invokes OpenSSH with the full hermetic isolation policy (`-F /dev/null`, `IdentitiesOnly=yes`,
    // `IdentityAgent=none`, `ForwardAgent=no`, `ForwardX11=no`, `ClearAllForwardings=yes`,
    // `BatchMode=yes`, `UserKnownHostsFile=/dev/null`, `GlobalKnownHostsFile=/dev/null`,
    // `-i <secrets/colab/ssh_ed25519>`, `-o ProxyCommand=<mock_colab> ... ssh --proxy-mode ...`,
    // stripped SSH_AUTH_SOCK/SSH_AGENT_PID) and runs the remote command locally with MOCK_COLAB_REMOTE_DIR.
    let bin_dir = mock_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let mock_ssh_path = bin_dir.join("ssh");
    let mock_ssh_script = format!(
        r#"#!/usr/bin/env python3
import os, subprocess, sys
from pathlib import Path

REMOTE_DIR = Path({remote_dir:?})
argv = sys.argv[1:]
if os.environ.get("SSH_AUTH_SOCK") or os.environ.get("SSH_AGENT_PID"):
    print("mock-ssh: SSH_AUTH_SOCK/SSH_AGENT_PID must be stripped", file=sys.stderr)
    sys.exit(91)

opts = []
identity = None
config_file = None
i = 0
while i < len(argv):
    a = argv[i]
    if a == "-o" and i + 1 < len(argv):
        opts.append(argv[i + 1])
        i += 2
    elif a == "-i" and i + 1 < len(argv):
        identity = argv[i + 1]
        i += 2
    elif a == "-F" and i + 1 < len(argv):
        config_file = argv[i + 1]
        i += 2
    elif a == "-T":
        i += 1
    else:
        break

required_opts = [
    "IdentitiesOnly=yes",
    "IdentityAgent=none",
    "ForwardAgent=no",
    "ForwardX11=no",
    "ClearAllForwardings=yes",
    "BatchMode=yes",
    "StrictHostKeyChecking=no",
    "UserKnownHostsFile=/dev/null",
    "GlobalKnownHostsFile=/dev/null",
]
if config_file != "/dev/null":
    print(f"mock-ssh: expected -F /dev/null, got {{config_file}}", file=sys.stderr)
    sys.exit(92)
for req in required_opts:
    if req not in opts:
        print(f"mock-ssh: missing required option {{req}} in {{opts}}", file=sys.stderr)
        sys.exit(93)
proxy_opts = [o for o in opts if o.startswith("ProxyCommand=")]
if len(proxy_opts) != 1 or "--proxy-mode" not in proxy_opts[0]:
    print(f"mock-ssh: missing --proxy-mode ProxyCommand in {{opts}}", file=sys.stderr)
    sys.exit(94)
if not identity or not Path(identity).is_file():
    print(f"mock-ssh: missing/invalid -i identity {{identity}}", file=sys.stderr)
    sys.exit(95)

if i + 2 != len(argv) or argv[i] != "root@colab-runtime":
    print(f"mock-ssh: expected target root@colab-runtime + remote cmd, got {{argv[i:]}}", file=sys.stderr)
    sys.exit(96)
remote_cmd = argv[i + 1]
env = os.environ.copy()
env["MOCK_COLAB_REMOTE_DIR"] = str(REMOTE_DIR)
rc = subprocess.call(["bash", "-c", remote_cmd], env=env)
sys.exit(rc)
"#,
        remote_dir = mock_dir.join("remote").display().to_string()
    );
    std::fs::write(&mock_ssh_path, mock_ssh_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&mock_ssh_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    script_path
}

fn colab_mock_path_env(mock_dir: &Path) -> String {
    let orig = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_string());
    format!("{}:{orig}", mock_dir.join("bin").display())
}

fn enable_colab_in_repo(
    root: &Path,
    colab_bin: &Path,
    max_concurrent: u32,
    monitor_poll_secs: u64,
    orphan_grace_secs: u64,
) {
    let cfg_path = root.join("peerswarm.toml");
    let mut raw = std::fs::read_to_string(&cfg_path).unwrap();
    raw.push_str(&format!(
        r#"
[colab]
enabled = true
colab_bin = "{}"
default_gpu = "G4"
max_concurrent_jobs = {}
default_cu_cap = 30.0
default_max_run_secs = 60
provision_timeout_secs = 30
idle_poll_secs = 300
active_poll_secs = 60
warn_low_balance_cu = 250.0
orphan_grace_secs = {}
session_prefix = "ps-j"
monitor_poll_secs = {}
"#,
        colab_bin.display(),
        max_concurrent,
        orphan_grace_secs,
        monitor_poll_secs
    ));
    std::fs::write(&cfg_path, raw).unwrap();
}

#[test]
fn test_colab_lane_happy_path_sync_and_verified_teardown() {
    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_env");
    let mock_bin = write_mock_colab_cli(&mock_dir);
    // Simulate 2.5 CU spent on stop
    {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        st["drop_on_stop"] = serde_json::json!(2.5);
        st["usage_rate"] = serde_json::json!(11.2);
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    }
    enable_colab_in_repo(&root, &mock_bin, 2, 1, 120);

    let input_file = root.join("input.txt");
    std::fs::write(&input_file, "hello-colab-oracle\n").unwrap();
    let output_file = root.join("out/result.txt");

    let bin = bin_path();
    let run_out = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "oracle-check",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--gpu",
            "G4",
            "--cu-cap",
            "15",
            "--max-run",
            "30",
            "--sync-in",
            &format!("{}:/content/input.txt", input_file.display()),
            "--sync-out",
            &format!("/content/result.txt:{}", output_file.display()),
            "--",
            "bash",
            "-lc",
            "cat \"$MOCK_COLAB_REMOTE_DIR/content/input.txt\" | tr a-z A-Z > \"$MOCK_COLAB_REMOTE_DIR/content/result.txt\" && echo ORACLE_OK",
        ])
        .output()
        .unwrap();
    assert!(
        run_out.status.success(),
        "job run --lane colab failed: {}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let job_json: serde_json::Value = serde_json::from_slice(&run_out.stdout).unwrap();
    let job_id = job_json["id"].as_i64().unwrap();
    assert_eq!(job_json["host"].as_str(), Some("colab"));
    assert_eq!(job_json["exec_mode"].as_str(), Some("colab"));

    let wait_out = Command::new(&bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &job_id.to_string(),
            "--timeout",
            "30",
        ])
        .output()
        .unwrap();
    assert!(
        wait_out.status.success(),
        "job wait failed: stderr={}",
        String::from_utf8_lossy(&wait_out.stderr)
    );

    // Sync-in + remote exec + sync-out all succeeded!
    let downloaded = std::fs::read_to_string(&output_file).unwrap();
    assert_eq!(downloaded, "HELLO-COLAB-ORACLE\n");

    // Verify server has ZERO active sessions remaining and colab_jobs recorded verified teardown + CU delta
    let st: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap())
            .unwrap();
    assert!(
        st["sessions"].as_object().unwrap().is_empty(),
        "server sessions must be empty after verified teardown: {st}"
    );

    let status_out = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "--json", "colab", "status"])
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let ov: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(ov["enabled"].as_bool(), Some(true));
    assert_eq!(ov["default_gpu"].as_str(), Some("G4"));
    assert_eq!(ov["balance_cu"].as_f64(), Some(4997.5));
    assert!(ov["active_jobs"].as_array().unwrap().is_empty());
    let recent = ov["recent_jobs"].as_array().unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0]["job_id"].as_i64(), Some(job_id));
    assert_eq!(recent[0]["state"].as_str(), Some("stopped"));
    assert_eq!(recent[0]["stop_reason"].as_str(), Some("completed"));
    assert_eq!(recent[0]["teardown_verified"].as_bool(), Some(true));
    assert_eq!(recent[0]["cu_start"].as_f64(), Some(5000.0));
    assert_eq!(recent[0]["cu_end"].as_f64(), Some(4997.5));
    assert_eq!(recent[0]["cu_spent"].as_f64(), Some(2.5));

    // Verify isolated per-job --config path was passed to colab new
    let calls = std::fs::read_to_string(mock_dir.join("calls.log")).unwrap();
    assert!(
        calls.contains(&format!("work/colab/job-{job_id}/sessions.json new -s ps-j{job_id}-oracle-check --gpu G4")),
        "expected isolated --config + G4 in calls.log:\n{calls}"
    );
}

#[test]
fn test_colab_lane_max_run_cu_cap_sigterm_provision_timeout_and_concurrency_cap() {
    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_guards");
    let mock_bin = write_mock_colab_cli(&mock_dir);
    // max_concurrent_jobs = 1, monitor_poll_secs = 1
    enable_colab_in_repo(&root, &mock_bin, 1, 1, 120);
    let bin = bin_path();

    let wait_job = |jid: i64, expected_rc: i32| {
        let out = Command::new(&bin)
            .args([
                "--root",
                root.to_str().unwrap(),
                "job",
                "wait",
                &jid.to_string(),
                "--timeout",
                "30",
            ])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(expected_rc),
            "job wait #{jid} exit mismatch: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    };

    let fetch_colab_row = |jid: i64| -> (String, Option<String>, bool, i64) {
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        conn.query_row(
            "SELECT cj.state, cj.stop_reason, cj.teardown_verified, COALESCE(j.exit_code, -1)
               FROM colab_jobs cj JOIN jobs j ON j.id = cj.job_id WHERE cj.job_id = ?1",
            rusqlite::params![jid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0, r.get(3)?)),
        )
        .unwrap()
    };

    let assert_server_empty = |label: &str| {
        let st: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
        )
        .unwrap();
        assert!(
            st["sessions"].as_object().unwrap().is_empty(),
            "{label}: server sessions not empty: {st}"
        );
    };

    // 0. Reject invalid --cu-cap <= 0
    let bad_cap = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "bad-cap",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "0",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!bad_cap.status.success(), "--cu-cap 0 must fail");

    // 1. --max-run timeout teardown
    let out1 = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxrun-test",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "20",
            "--max-run",
            "2",
            "--",
            "sleep",
            "20",
        ])
        .output()
        .unwrap();
    assert!(out1.status.success(), "stderr={}", String::from_utf8_lossy(&out1.stderr));
    let jid1 = serde_json::from_slice::<serde_json::Value>(&out1.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    wait_job(jid1, 124);
    let (st1, reason1, ver1, rc1) = fetch_colab_row(jid1);
    assert_eq!(st1, "stopped");
    assert_eq!(reason1.as_deref(), Some("max_run_exceeded"));
    assert!(ver1, "max-run teardown must be verified");
    assert_eq!(rc1, 124);
    assert_server_empty("after max_run");

    // 2. --cu-cap enforcement teardown (balance drops 12 CU on usage poll > cap 10)
    {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        st["drop_per_usage_call"] = serde_json::json!(12.0);
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    }
    let out2 = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "cucap-test",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--max-run",
            "30",
            "--",
            "sleep",
            "20",
        ])
        .output()
        .unwrap();
    assert!(out2.status.success(), "stderr={}", String::from_utf8_lossy(&out2.stderr));
    let jid2 = serde_json::from_slice::<serde_json::Value>(&out2.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    wait_job(jid2, 125);
    let (st2, reason2, ver2, rc2) = fetch_colab_row(jid2);
    assert_eq!(st2, "stopped");
    assert_eq!(reason2.as_deref(), Some("cu_cap_exceeded"));
    assert!(ver2, "cu-cap teardown must be verified");
    assert_eq!(rc2, 125);
    assert_server_empty("after cu_cap");

    // Reset drop_per_usage_call
    {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        st["drop_per_usage_call"] = serde_json::json!(0.0);
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    }

    // 3. Concurrency cap (max_concurrent_jobs = 1) + SIGTERM (`peerswarm job stop`) teardown
    let out3 = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "sigterm-test",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "20",
            "--max-run",
            "30",
            "--",
            "sleep",
            "25",
        ])
        .output()
        .unwrap();
    assert!(out3.status.success(), "stderr={}", String::from_utf8_lossy(&out3.stderr));
    let jid3 = serde_json::from_slice::<serde_json::Value>(&out3.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();

    // Wait briefly until session is provisioned & running
    for _ in 0..40 {
        let st_cur: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
        )
        .unwrap();
        if !st_cur["sessions"].as_object().unwrap().is_empty() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    // Second concurrent Colab job MUST be rejected while jid3 is active!
    let conc_reject = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "second-blocked",
            "--peer",
            "claude",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        !conc_reject.status.success(),
        "second concurrent colab job must be rejected when max_concurrent_jobs=1"
    );
    let conc_err = String::from_utf8_lossy(&conc_reject.stderr);
    assert!(
        conc_err.contains("concurrency cap"),
        "expected concurrency cap message, got: {conc_err}"
    );

    // Stop jid3 cleanly via `peerswarm job stop` (SIGTERM -> verified teardown)
    let stop_out = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "stop", &jid3.to_string()])
        .output()
        .unwrap();
    assert!(
        stop_out.status.success(),
        "job stop failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );
    let (st3, _reason3, ver3, _rc3) = fetch_colab_row(jid3);
    assert_eq!(st3, "stopped");
    assert!(ver3, "SIGTERM job stop teardown must be verified");
    assert_server_empty("after sigterm stop");

    // 4. Provisioning timeout cleanup (colab new writes sessions.json then hangs 20s, timeout=2s)
    {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        st["provision_hang_secs"] = serde_json::json!(20.0);
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    }
    let out4 = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "prov-timeout",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--provision-timeout",
            "2",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(out4.status.success(), "stderr={}", String::from_utf8_lossy(&out4.stderr));
    let jid4 = serde_json::from_slice::<serde_json::Value>(&out4.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    wait_job(jid4, 124);
    let (st4, reason4, ver4, rc4) = fetch_colab_row(jid4);
    assert_eq!(st4, "failed");
    assert_eq!(reason4.as_deref(), Some("provision_timeout"));
    assert!(ver4, "provision timeout must STILL stop and verify session gone");
    assert_eq!(rc4, 124);
    assert_server_empty("after provision_timeout");
}

#[test]
fn test_colab_orphan_watchdog_and_dashboard_api_contract() {
    use peerswarm::{colab, push, server};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_watchdog");
    let mock_bin = write_mock_colab_cli(&mock_dir);
    enable_colab_in_repo(&root, &mock_bin, 2, 1, 120);

    let ws = Workspace::discover(Some(&root)).unwrap();
    let keys = push::ensure_operator_keys(&ws).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Seed 2 DB jobs:
    // - job #1: terminal ('failed') whose Colab session leaked on server as `[?] m-s-leaked1`
    // - job #2: live ('running', PID = current process) whose Colab session is active
    let now = chrono::Utc::now().to_rfc3339();
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, finished_at, last_checked_at, exec_mode)
         VALUES ('leaked-job', 'u1.service', 'colab', 'claude', '.', '[]', 'true', 'a.log', 'a.exit', 'failed', ?1, ?1, ?1, 'colab')",
        rusqlite::params![now],
    )
    .unwrap();
    let leaked_jid = conn.last_insert_rowid();
    let leaked_cfg = colab::job_colab_config_path(&ws, leaked_jid);
    std::fs::create_dir_all(leaked_cfg.parent().unwrap()).unwrap();
    std::fs::write(
        &leaked_cfg,
        serde_json::json!({
            format!("ps-j{leaked_jid}-leaked"): {
                "name": format!("ps-j{leaked_jid}-leaked"),
                "endpoint": "m-s-leaked1"
            }
        })
        .to_string(),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, teardown_verified)
         VALUES (?1, ?2, 'm-s-leaked1', ?3, 'G4', 0, 20.0, 3600, 'failed', ?4, 0)",
        rusqlite::params![leaked_jid, format!("ps-j{leaked_jid}-leaked"), leaked_cfg.display().to_string(), now],
    )
    .unwrap();

    let my_pid = std::process::id() as i64;
    let my_ticks = peerswarm::proc_util::read_proc_stat(my_pid)
        .map(|s| s.start_ticks)
        .unwrap_or(0);
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, pid, pid_start_ticks, started_at, last_checked_at, exec_mode)
         VALUES ('live-job', 'u2.service', 'colab', 'agy', '.', '[]', 'sleep 60', 'b.log', 'b.exit', 'running', ?1, ?2, ?3, ?3, 'colab')",
        rusqlite::params![my_pid, my_ticks, now],
    )
    .unwrap();
    let live_jid = conn.last_insert_rowid();
    let live_cfg = colab::job_colab_config_path(&ws, live_jid);
    std::fs::create_dir_all(live_cfg.parent().unwrap()).unwrap();
    std::fs::write(
        &live_cfg,
        serde_json::json!({
            format!("ps-j{live_jid}-live"): {
                "name": format!("ps-j{live_jid}-live"),
                "endpoint": "m-s-live2"
            }
        })
        .to_string(),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, started_at, teardown_verified)
         VALUES (?1, ?2, 'm-s-live2', ?3, 'G4', 0, 30.0, 7200, 'running', ?4, ?4, 0)",
        rusqlite::params![live_jid, format!("ps-j{live_jid}-live"), live_cfg.display().to_string(), now],
    )
    .unwrap();

    // Seed mock server with 5 sessions:
    // 1. leaked swarm session (`m-s-leaked1`, proven via isolated sessions.json + colab_jobs!)
    // 2. human session matching prefix `ps-j999-human` WITHOUT durable endpoint proof -> NEVER STOPPED!
    // 3. human session with SAME NAME as leaked job (`ps-j<id>-leaked`) at DIFFERENT endpoint -> NEVER STOPPED!
    // 4. live active swarm session (`m-s-live2`) -> NEVER STOPPED!
    // 5. human interactive session (`tj-interactive`) -> NEVER STOPPED!
    std::fs::write(
        mock_dir.join("server_state.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "balance_cu": 4820.5,
            "usage_rate": 22.4,
            "drop_per_usage_call": 0.0,
            "drop_on_stop": 0.0,
            "provision_hang_secs": 0.0,
            "sessions": {
                "m-s-leaked1": { "name": format!("ps-j{leaked_jid}-leaked"), "hardware": "G4", "shape": "STANDARD", "variant": "GPU", "default_visible_name": "?" },
                "m-s-human-prefix": { "name": "ps-j999-human", "hardware": "G4", "shape": "STANDARD", "variant": "GPU", "default_visible_name": "ps-j999-human" },
                "m-s-human-samename": { "name": format!("ps-j{leaked_jid}-leaked"), "hardware": "A100", "shape": "HIGH_RAM", "variant": "GPU", "default_visible_name": format!("ps-j{leaked_jid}-leaked") },
                "m-s-live2": { "name": format!("ps-j{live_jid}-live"), "hardware": "G4", "shape": "STANDARD", "variant": "GPU", "default_visible_name": "?" },
                "m-s-human42": { "name": "tj-interactive", "hardware": "A100", "shape": "HIGH_RAM", "variant": "GPU", "default_visible_name": "tj-interactive" }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    // Tick 1 (within 120s grace window): ONLY proven `m-s-leaked1` enters grace_wait;
    // unproven prefix/same-name sessions trigger manual-inspection alerts and are NEVER stopped!
    let rep1 = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert!(rep1.reaped.is_empty(), "must wait for orphan_grace_secs before reaping");
    assert_eq!(rep1.pending_orphans.len(), 1, "only durable-endpoint orphan should be pending: {rep1:?}");
    assert_eq!(rep1.pending_orphans[0].endpoint, "m-s-leaked1");
    assert_eq!(rep1.unmanaged_sessions.len(), 3, "human + prefix-only + same-name-diff-ep are unmanaged");
    assert_eq!(rep1.unproven_alerts.len(), 2, "prefix-only and same-name-diff-ep should alert master once");

    // Age ONLY the proven orphan `ep:m-s-leaked1` past 120s grace window (keep unproven alert cooldown fresh!)
    let old_ts = (chrono::Utc::now() - chrono::Duration::seconds(300)).to_rfc3339();
    conn.execute(
        "UPDATE colab_orphan_seen SET first_seen_at = ?1 WHERE session_key = 'ep:m-s-leaked1'",
        rusqlite::params![old_ts],
    )
    .unwrap();

    // Tick 2 (past grace window): ONLY proven `m-s-leaked1` reaped + verified!
    // Unproven `ps-j999-human`, same-name `m-s-human-samename`, live `m-s-live2`, and `tj-interactive` ALL untouched!
    let rep2 = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(rep2.reaped.len(), 1, "ONLY durable-endpoint orphan may be reaped: {rep2:?}");
    assert_eq!(rep2.reaped[0].endpoint, "m-s-leaked1");
    assert_eq!(rep2.reaped[0].action, "reaped");
    assert!(rep2.reaped[0].verified);
    assert!(rep2.unproven_alerts.is_empty(), "unproven inspection alerts must be rate-limited");

    let st_after: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
    )
    .unwrap();
    let sess_map = st_after["sessions"].as_object().unwrap();
    assert!(!sess_map.contains_key("m-s-leaked1"), "proven leaked1 must be reaped");
    assert!(sess_map.contains_key("m-s-human-prefix"), "prefix-only human session MUST NEVER be auto-stopped!");
    assert!(sess_map.contains_key("m-s-human-samename"), "same-name different-endpoint session MUST NEVER be auto-stopped!");
    assert!(sess_map.contains_key("m-s-live2"), "live swarm session must remain");
    assert!(sess_map.contains_key("m-s-human42"), "human session MUST NEVER be stopped!");

    // Verify high-priority alert mails sent to master ('agy'): 1 reap alert + 2 unproven inspection alerts
    let reap_alert_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND priority = 'high' AND subject LIKE 'Colab orphan session reaped:%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(reap_alert_count, 1, "expected 1 orphan reap alert mail to master");
    let unproven_alert_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND priority = 'high' AND subject LIKE 'Unproven Colab session requires manual inspection:%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(unproven_alert_count, 2, "expected 2 rate-limited unproven inspection alert mails to master");

    // Verify usage-only telemetry snapshot (sessions = None) does NOT wipe active_sessions in API ([NIT])!
    colab::record_telemetry(
        &conn,
        &chrono::Utc::now().to_rfc3339(),
        Some(&colab::ColabUsage {
            balance_cu: 4819.0,
            usage_rate_cu_hr: 22.4,
            active_assignments: 4,
        }),
        None,
        None,
    )
    .unwrap();

    // Verify leaked job row transitioned to state='orphaned' with teardown_verified=1
    let (leaked_state, leaked_ver): (String, i64) = conn
        .query_row(
            "SELECT state, teardown_verified FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![leaked_jid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(leaked_state, "orphaned");
    assert_eq!(leaked_ver, 1);

    // Start dashboard HTTP server on ephemeral port and verify §9.11 API contract
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let ver = Arc::new(AtomicU64::new(1));
    let ws_srv = ws.clone();
    let stop_srv = Arc::clone(&stop);
    let ver_srv = Arc::clone(&ver);
    let handle = thread::spawn(move || {
        let _ = server::serve_listener(listener, ws_srv, stop_srv, ver_srv);
    });
    thread::sleep(Duration::from_millis(80));

    let http_get = |path: &str, token: Option<&str>| -> (u16, String) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let auth_hdr = token
            .map(|t| format!("X-Operator-Token: {t}\r\n"))
            .unwrap_or_default();
        let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth_hdr}Connection: close\r\n\r\n");
        s.write_all(req.as_bytes()).unwrap();
        let mut buf = String::new();
        let _ = s.read_to_string(&mut buf);
        let status = buf
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .unwrap_or(0);
        let body = buf.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
        (status, body)
    };

    // Unauthenticated GET /api/colab MUST fail closed (401)
    let (unauth_st, _) = http_get("/api/colab", None);
    assert_eq!(unauth_st, 401, "/api/colab must require operator auth");

    // Authenticated GET /api/colab preserves balance from usage-only tick AND active_sessions from last full poll!
    let (st_colab, body_colab) = http_get("/api/colab", Some(&keys.operator_token));
    assert_eq!(st_colab, 200, "GET /api/colab failed: {body_colab}");
    let colab_json: serde_json::Value = serde_json::from_str(&body_colab).unwrap();
    assert_eq!(colab_json["enabled"].as_bool(), Some(true));
    assert_eq!(colab_json["balance_cu"].as_f64(), Some(4819.0));
    assert_eq!(colab_json["usage_rate_cu_hr"].as_f64(), Some(22.4));
    assert_eq!(colab_json["max_concurrent_jobs"].as_u64(), Some(2));
    assert_eq!(colab_json["warn_low_balance_cu"].as_f64(), Some(250.0));
    assert_eq!(colab_json["low_balance"].as_bool(), Some(false));
    assert_eq!(colab_json["default_gpu"].as_str(), Some("G4"));
    assert!(colab_json["last_sampled_at"].as_str().is_some());
    assert!(colab_json["sessions_sampled_at"].as_str().is_some());
    assert!(colab_json["error"].is_null());
    assert_eq!(
        colab_json["active_sessions"].as_array().unwrap().len(),
        4,
        "usage-only telemetry tick must not wipe active_sessions"
    );
    assert_eq!(colab_json["unmanaged_sessions_count"].as_u64(), Some(3));
    assert_eq!(colab_json["active_jobs"].as_array().unwrap().len(), 1);
    assert_eq!(colab_json["recent_jobs"].as_array().unwrap().len(), 1);

    // Authenticated GET /api/snapshot and GET /api/overview include `colab` and capability `"colab"`
    for ep in ["/api/snapshot", "/api/overview"] {
        let (st_ep, body_ep) = http_get(ep, Some(&keys.operator_token));
        assert_eq!(st_ep, 200, "GET {ep} failed");
        let snap: serde_json::Value = serde_json::from_str(&body_ep).unwrap();
        let caps = snap["capabilities"].as_array().unwrap();
        assert!(
            caps.iter().any(|c| c.as_str() == Some("colab")),
            "{ep} missing 'colab' capability"
        );
        assert_eq!(snap["colab"]["balance_cu"].as_f64(), Some(4819.0));
        assert_eq!(snap["colab"]["active_sessions"].as_array().unwrap().len(), 4);
        assert_eq!(snap["colab"]["default_gpu"].as_str(), Some("G4"));
        assert_eq!(snap["colab"]["active_jobs"].as_array().unwrap().len(), 1);
    }

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_colab_review147_fail_closed_billing_sync_out_and_unverified_capacity() {
    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_r147");
    let mock_bin = write_mock_colab_cli(&mock_dir);
    // max_concurrent_jobs = 1, monitor_poll_secs = 1
    enable_colab_in_repo(&root, &mock_bin, 1, 1, 120);
    let bin = bin_path();

    let set_mock_fields = |updates: serde_json::Value| {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        for (k, v) in updates.as_object().unwrap() {
            st[k] = v.clone();
        }
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    };

    let fetch_row = |jid: i64| -> (String, Option<String>, bool, i64) {
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        conn.query_row(
            "SELECT cj.state, cj.stop_reason, cj.teardown_verified, COALESCE(j.exit_code, -1)
               FROM colab_jobs cj JOIN jobs j ON j.id = cj.job_id WHERE cj.job_id = ?1",
            rusqlite::params![jid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0, r.get(3)?)),
        )
        .unwrap()
    };

    let input_file = root.join("payload.txt");
    std::fs::write(&input_file, "data").unwrap();
    let out_file = root.join("downloads/out.txt");

    // 1. [IMPORTANT 3] Requested --sync-out failure MUST fail the job even if remote command exits 0!
    set_mock_fields(serde_json::json!({ "fail_download": true }));
    let r_so = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "syncout-fail",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "15",
            "--max-run",
            "30",
            "--sync-out",
            &format!("/content/missing.txt:{}", out_file.display()),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_so.status.success(), "stderr={}", String::from_utf8_lossy(&r_so.stderr));
    let jid_so = serde_json::from_slice::<serde_json::Value>(&r_so.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_so = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_so.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(w_so.status.code(), Some(126), "sync-out failure must exit 126");
    let (st_so, reason_so, ver_so, rc_so) = fetch_row(jid_so);
    assert_eq!(st_so, "failed");
    assert_eq!(reason_so.as_deref(), Some("sync_out_failed"));
    assert!(ver_so);
    assert_eq!(rc_so, 126);
    set_mock_fields(serde_json::json!({ "fail_download": false }));

    // 2. [IMPORTANT 1a] --max-run enforced during --sync-in AND skips --sync-out!
    let _ = std::fs::remove_file(mock_dir.join("calls.log"));
    set_mock_fields(serde_json::json!({ "upload_hang_secs": 20.0 }));
    let r_up = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "syncin-maxrun",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "15",
            "--max-run",
            "2",
            "--sync-in",
            &format!("{}:/content/payload.txt", input_file.display()),
            "--sync-out",
            &format!("/content/out.txt:{}", out_file.display()),
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_up.status.success(), "stderr={}", String::from_utf8_lossy(&r_up.stderr));
    let jid_up = serde_json::from_slice::<serde_json::Value>(&r_up.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_up = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_up.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(w_up.status.code(), Some(124));
    let (st_up, reason_up, ver_up, _) = fetch_row(jid_up);
    assert_eq!(st_up, "stopped");
    assert_eq!(reason_up.as_deref(), Some("max_run_exceeded"));
    assert!(ver_up);
    let calls_up = std::fs::read_to_string(mock_dir.join("calls.log")).unwrap();
    assert!(!calls_up.contains(" download "), "aborted job must skip --sync-out: {calls_up}");
    set_mock_fields(serde_json::json!({ "upload_hang_secs": 0.0 }));

    // 3. [IMPORTANT 1b] Repeated `colab usage` failure fails closed with `telemetry_unavailable` and skips --sync-out!
    let _ = std::fs::remove_file(mock_dir.join("calls.log"));
    set_mock_fields(serde_json::json!({ "usage_calls": 0, "fail_usage_after": 1 }));
    let r_tel = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "telemetry-fail",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "15",
            "--max-run",
            "30",
            "--sync-out",
            &format!("/content/out.txt:{}", out_file.display()),
            "--",
            "sleep",
            "20",
        ])
        .output()
        .unwrap();
    assert!(r_tel.status.success(), "stderr={}", String::from_utf8_lossy(&r_tel.stderr));
    let jid_tel = serde_json::from_slice::<serde_json::Value>(&r_tel.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_tel = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_tel.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(w_tel.status.code(), Some(127), "telemetry outage must exit 127");
    let (st_tel, reason_tel, ver_tel, _) = fetch_row(jid_tel);
    assert_eq!(st_tel, "failed");
    assert_eq!(reason_tel.as_deref(), Some("telemetry_unavailable"));
    assert!(ver_tel);
    let calls_tel = std::fs::read_to_string(mock_dir.join("calls.log")).unwrap();
    assert!(!calls_tel.contains(" download "), "telemetry abort must skip --sync-out");
    set_mock_fields(serde_json::json!({ "fail_usage_after": serde_json::Value::Null }));

    // 4. [BLOCKER 2] Interrupted provisioning BEFORE endpoint is written to sessions.json while
    //    unknown `[?]` assignment exists on server -> MUST stay `teardown_unverified`, hold capacity, and alert master!
    set_mock_fields(serde_json::json!({
        "provision_hang_secs": 20.0,
        "provision_skip_local_cfg": true
    }));
    let r_leak = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "prov-leak",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--provision-timeout",
            "2",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_leak.status.success());
    let jid_leak = serde_json::from_slice::<serde_json::Value>(&r_leak.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let _ = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_leak.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    let (st_leak, reason_leak, ver_leak, _) = fetch_row(jid_leak);
    assert_eq!(st_leak, "teardown_unverified");
    assert_eq!(reason_leak.as_deref(), Some("provision_timeout"));
    assert!(!ver_leak, "unknown [?] server assignment must NOT verify teardown!");

    // Concurrency slot MUST remain held while job #jid_leak is teardown_unverified!
    set_mock_fields(serde_json::json!({
        "provision_hang_secs": 0.0,
        "provision_skip_local_cfg": false
    }));
    let blocked_by_unver = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "blocked-by-unverified",
            "--peer",
            "claude",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        !blocked_by_unver.status.success(),
        "teardown_unverified job MUST continue holding concurrency slot!"
    );

    // Master received high-priority alert about unverified teardown
    {
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        let alerts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND priority = 'high' AND subject LIKE 'Colab teardown NOT verified%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(alerts >= 1, "expected high-priority unverified-teardown alert mail");
    }

    // Clear the unknown server session manually and reconcile via two clean `peerswarm colab reap`
    // polls separated by >= 15s (Review #241 I2: single empty check / --force never skips check 2) -> slot releases!
    set_mock_fields(serde_json::json!({ "sessions": {} }));
    let reap_clear_1 = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "colab", "reap", "--force"])
        .output()
        .unwrap();
    assert!(reap_clear_1.status.success());
    let (_, _, ver_after_1, _) = fetch_row(jid_leak);
    assert!(!ver_after_1, "Review #241 I2: single empty poll (--force) must NOT verify endpointless job yet");
    {
        let ws_r = Workspace::discover(Some(&root)).unwrap();
        let conn_r = open_workspace_db(&ws_r).unwrap();
        let backdated = (chrono::Utc::now() - chrono::Duration::seconds(20)).to_rfc3339();
        peerswarm::db::set_meta(&conn_r, &format!("colab_absent_check1:{jid_leak}"), &backdated).unwrap();
    }
    let reap_clear = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "colab", "reap", "--force"])
        .output()
        .unwrap();
    assert!(reap_clear.status.success());
    let (_, _, ver_after_clear, _) = fetch_row(jid_leak);
    assert!(ver_after_clear, "reconcile should verify absence after second clean check past recheck delay");

    // 5. [IMPORTANT 2] `peerswarm job stop` with failing `colab stop` (`refuse_stop = true`) MUST
    //    return non-zero error AND hold concurrency slot until resolved!
    set_mock_fields(serde_json::json!({ "refuse_stop": true }));
    let r_unstop = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "refuse-stop-job",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "15",
            "--max-run",
            "30",
            "--",
            "sleep",
            "25",
        ])
        .output()
        .unwrap();
    assert!(r_unstop.status.success(), "stderr={}", String::from_utf8_lossy(&r_unstop.stderr));
    let jid_unstop = serde_json::from_slice::<serde_json::Value>(&r_unstop.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    for _ in 0..40 {
        let st_cur: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
        )
        .unwrap();
        if !st_cur["sessions"].as_object().unwrap().is_empty() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    // `job stop` MUST fail non-zero because teardown could not be verified!
    let bad_stop = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "stop", &jid_unstop.to_string()])
        .output()
        .unwrap();
    assert!(
        !bad_stop.status.success(),
        "peerswarm job stop MUST return non-zero when remote Colab teardown is unverified!"
    );
    let stop_err = String::from_utf8_lossy(&bad_stop.stderr);
    assert!(
        stop_err.contains("could NOT be verified"),
        "expected honest unverified teardown error, got: {stop_err}"
    );
    let (st_un, _, ver_un, _) = fetch_row(jid_unstop);
    assert_eq!(st_un, "teardown_unverified");
    assert!(!ver_un);

    // Concurrency slot is STILL held!
    let blocked2 = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "blocked-after-bad-stop",
            "--peer",
            "claude",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!blocked2.status.success(), "unverified stopped job must still hold capacity");

    // Once backend recovers (`refuse_stop = false`), `peerswarm colab reap --force` stops & verifies it
    // and releases the concurrency slot!
    set_mock_fields(serde_json::json!({ "refuse_stop": false }));
    let reap_ok = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "colab", "reap", "--force"])
        .output()
        .unwrap();
    assert!(reap_ok.status.success());
    let (_, _, ver_reaped, _) = fetch_row(jid_unstop);
    assert!(ver_reaped, "colab reap --force must verify teardown and release capacity");
}

#[test]
fn test_colab_review151_strict_proof_baseline_fail_closed_final_cap_and_fresh_reconcile() {
    use peerswarm::colab;

    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_r151");
    let mock_bin = write_mock_colab_cli(&mock_dir);
    // Use monitor_poll_secs = 60 so short jobs test phase-boundary / final CU enforcement!
    enable_colab_in_repo(&root, &mock_bin, 2, 60, 120);
    let bin = bin_path();

    let set_mock_fields = |updates: serde_json::Value| {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        for (k, v) in updates.as_object().unwrap() {
            st[k] = v.clone();
        }
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    };

    let fetch_row = |jid: i64| -> (String, Option<String>, Option<String>, bool, Option<f64>, i64) {
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        conn.query_row(
            "SELECT cj.state, cj.stop_reason, cj.endpoint, cj.teardown_verified, cj.cu_spent, COALESCE(j.exit_code, -1)
               FROM colab_jobs cj JOIN jobs j ON j.id = cj.job_id WHERE cj.job_id = ?1",
            rusqlite::params![jid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, i64>(3)? != 0, r.get(4)?, r.get(5)?)),
        )
        .unwrap()
    };

    // 1. [IMPORTANT 1] Baseline `colab usage` failure MUST refuse BEFORE `colab new` (0 `new` calls)!
    let _ = std::fs::remove_file(mock_dir.join("calls.log"));
    set_mock_fields(serde_json::json!({ "usage_calls": 0, "fail_usage_after": 0 }));
    let r_base = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "baseline-fail",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_base.status.success(), "stderr={}", String::from_utf8_lossy(&r_base.stderr));
    let jid_base = serde_json::from_slice::<serde_json::Value>(&r_base.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_base = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_base.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(w_base.status.code(), Some(127), "baseline usage failure must exit 127");
    let (st_b, reason_b, ep_b, ver_b, _, _) = fetch_row(jid_base);
    assert_eq!(st_b, "failed");
    assert_eq!(reason_b.as_deref(), Some("telemetry_unavailable"));
    assert!(ep_b.is_none());
    assert!(ver_b, "no VM was allocated so slot must not remain stuck");
    let calls_base = std::fs::read_to_string(mock_dir.join("calls.log")).unwrap();
    assert!(!calls_base.contains(" new "), "baseline usage failure MUST NEVER call `colab new`: {calls_base}");
    set_mock_fields(serde_json::json!({ "fail_usage_after": serde_json::Value::Null }));

    // 2. [BLOCKER] `colab new` exits 0 without writing isolated `sessions.json` while server lists
    //    a session with the SAME display name -> MUST NOT infer endpoint by name, MUST NOT stop it,
    //    MUST mark `teardown_unverified`, and MUST alert `master`!
    let _ = std::fs::remove_file(mock_dir.join("calls.log"));
    set_mock_fields(serde_json::json!({
        "provision_skip_local_cfg": true,
        "provision_visible_by_name": true,
        "provision_hang_secs": 0.0
    }));
    let r_noep = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "no-endpoint",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_noep.status.success());
    let jid_noep = serde_json::from_slice::<serde_json::Value>(&r_noep.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_noep = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_noep.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert!(!w_noep.status.success(), "missing isolated endpoint must fail");
    let (st_ne, reason_ne, ep_ne, ver_ne, _, _) = fetch_row(jid_noep);
    assert_eq!(st_ne, "teardown_unverified");
    assert_eq!(reason_ne.as_deref(), Some("provision_no_endpoint"));
    assert!(ep_ne.is_none(), "MUST NEVER infer endpoint by display name!");
    assert!(!ver_ne);
    let calls_noep = std::fs::read_to_string(mock_dir.join("calls.log")).unwrap();
    assert!(!calls_noep.contains(" stop "), "MUST NOT call `colab stop` without isolated config proof: {calls_noep}");
    // Verify the server session was NOT stopped and master received alert
    let st_noep: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(st_noep["sessions"].as_object().unwrap().len(), 1, "unproven session must remain untouched");
    {
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        let alerts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND priority = 'high' AND subject LIKE 'Colab teardown NOT verified%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(alerts >= 1);
    }
    // Clean up server state & reconcile job #jid_noep
    set_mock_fields(serde_json::json!({
        "provision_skip_local_cfg": false,
        "provision_visible_by_name": false,
        "sessions": {}
    }));
    let _ = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "colab", "reap", "--force"])
        .output()
        .unwrap();

    // 3. [IMPORTANT 1] Short job whose spend exceeds `--cu-cap` on final sample (monitor_poll_secs=60)
    //    MUST enforce `--cu-cap` and exit 125 (`cu_cap_exceeded`)!
    set_mock_fields(serde_json::json!({ "drop_on_stop": 25.0 }));
    let r_cap = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "short-overcap",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_cap.status.success());
    let jid_cap = serde_json::from_slice::<serde_json::Value>(&r_cap.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_cap = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_cap.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(w_cap.status.code(), Some(125), "short job exceeding cu_cap at final check must exit 125");
    let (st_c, reason_c, _, ver_c, spent_c, rc_c) = fetch_row(jid_cap);
    assert_eq!(st_c, "stopped");
    assert_eq!(reason_c.as_deref(), Some("cu_cap_exceeded"));
    assert!(ver_c);
    assert!(spent_c.unwrap_or(0.0) >= 25.0);
    assert_eq!(rc_c, 125);
    set_mock_fields(serde_json::json!({ "drop_on_stop": 0.0 }));

    // 4. [IMPORTANT 2] Stale pre-allocation listing race in `poll_and_reap_once`:
    //    On the 1st `colab sessions` call (which returns empty), the mock hook injects a new dead
    //    unverified `colab_jobs` row + active server session `m-s-raced-ep` BEFORE `poll_and_reap_once`
    //    reads `colab_jobs`. Because reconciliation performs a FRESH post-death `colab sessions`
    //    query, it MUST see `m-s-raced-ep` active and MUST NOT falsely mark `teardown_verified = 1`!
    let ws = Workspace::discover(Some(&root)).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let raced_cfg = ws.work_dir.join("colab/job-raced/sessions.json");
    std::fs::create_dir_all(raced_cfg.parent().unwrap()).unwrap();
    std::fs::write(
        &raced_cfg,
        serde_json::json!({
            "ps-j888-raced": { "name": "ps-j888-raced", "endpoint": "m-s-raced-ep" }
        })
        .to_string(),
    )
    .unwrap();
    set_mock_fields(serde_json::json!({
        "sessions": {},
        "sessions_calls": 0,
        "race_hook_on_first_sessions": {
            "db_path": ws.db_path.display().to_string(),
            "session_name": "ps-j888-raced",
            "endpoint": "m-s-raced-ep",
            "config_path": raced_cfg.display().to_string()
        }
    }));

    let rep_race = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert!(
        rep_race.reconciled_absent_jobs.is_empty(),
        "stale pre-allocation empty listing MUST NOT falsely reconcile post-listing job as absent! rep={rep_race:?}"
    );
    let raced_ver: i64 = conn
        .query_row(
            "SELECT teardown_verified FROM colab_jobs WHERE endpoint = 'm-s-raced-ep'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(raced_ver, 0, "raced active endpoint must remain teardown_verified=0");

    // Once `m-s-raced-ep` is actually gone from the server, the next fresh poll reconciles it!
    set_mock_fields(serde_json::json!({ "sessions": {} }));
    let rep_clear = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(rep_clear.reconciled_absent_jobs.len(), 1);
    let raced_ver_after: i64 = conn
        .query_row(
            "SELECT teardown_verified FROM colab_jobs WHERE endpoint = 'm-s-raced-ep'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(raced_ver_after, 1);
}

#[test]
fn test_colab_review154_post_alloc_telemetry_required_and_post_select_liveness() {
    use peerswarm::colab;

    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_r154");
    let mock_bin = write_mock_colab_cli(&mock_dir);
    enable_colab_in_repo(&root, &mock_bin, 2, 1, 120);
    let bin = bin_path();

    let set_mock_fields = |updates: serde_json::Value| {
        let sf = mock_dir.join("server_state.json");
        let mut st: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        for (k, v) in updates.as_object().unwrap() {
            st[k] = v.clone();
        }
        std::fs::write(&sf, serde_json::to_string_pretty(&st).unwrap()).unwrap();
    };

    let fetch_row = |jid: i64| -> (String, Option<String>, bool, i64) {
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = open_workspace_db(&ws).unwrap();
        conn.query_row(
            "SELECT cj.state, cj.stop_reason, cj.teardown_verified, COALESCE(j.exit_code, -1)
               FROM colab_jobs cj JOIN jobs j ON j.id = cj.job_id WHERE cj.job_id = ?1",
            rusqlite::params![jid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0, r.get(3)?)),
        )
        .unwrap()
    };

    // (a1) Fast no-sync job (`true`) where baseline usage (#1) succeeds, then EVERY post-allocation
    //      `colab usage` fails (post-provision, post-ssh, AND final check) -> MUST NOT exit 0!
    //      Must fail closed with exit 127 (`telemetry_unavailable`).
    set_mock_fields(serde_json::json!({ "usage_calls": 0, "fail_usage_after": 1 }));
    let r_fast = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "fast-no-post-usage",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_fast.status.success(), "stderr={}", String::from_utf8_lossy(&r_fast.stderr));
    let jid_fast = serde_json::from_slice::<serde_json::Value>(&r_fast.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_fast = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_fast.to_string(), "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(
        w_fast.status.code(),
        Some(127),
        "fast job with zero successful post-allocation usage samples must fail closed (127)"
    );
    let (st_f, reason_f, ver_f, rc_f) = fetch_row(jid_fast);
    assert_eq!(st_f, "failed");
    assert_eq!(reason_f.as_deref(), Some("telemetry_unavailable"));
    assert!(ver_f);
    assert_eq!(rc_f, 127);

    // (a2) Mid-provision usage outage: `colab new` hangs 15s while `monitor_poll_secs = 1` and
    //      `fail_usage_after = 1` -> mid-provision usage loop aborts well before 15s with exit 127!
    set_mock_fields(serde_json::json!({
        "usage_calls": 0,
        "fail_usage_after": 1,
        "provision_hang_secs": 15.0
    }));
    let t0 = std::time::Instant::now();
    let r_prov = Command::new(&bin)
        .env("PATH", colab_mock_path_env(&mock_dir))
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "mid-prov-usage-fail",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "10",
            "--provision-timeout",
            "20",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_prov.status.success());
    let jid_prov = serde_json::from_slice::<serde_json::Value>(&r_prov.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let w_prov = Command::new(&bin)
        .args(["--root", root.to_str().unwrap(), "job", "wait", &jid_prov.to_string(), "--timeout", "20"])
        .output()
        .unwrap();
    assert_eq!(w_prov.status.code(), Some(127));
    assert!(
        t0.elapsed().as_secs() < 12,
        "mid-provision telemetry guard should abort before 15s hang (took {:?})",
        t0.elapsed()
    );
    let (st_p, reason_p, ver_p, _) = fetch_row(jid_prov);
    assert_eq!(st_p, "failed");
    assert_eq!(reason_p.as_deref(), Some("telemetry_unavailable"));
    assert!(ver_p);

    // (b) Candidate liveness checked AFTER selecting candidates (before authoritative `query_colab_sessions`):
    //     A freshly inserted `running` job (even with `pid = NULL` and empty server sessions) must NOT
    //     be classified as dead or trigger a fresh post-death reconcile; once its `jobs.status` transitions
    //     to `failed`, the post-SELECT check confirms death and reconciles via a fresh authoritative query.
    set_mock_fields(serde_json::json!({
        "fail_usage_after": serde_json::Value::Null,
        "provision_hang_secs": 0.0,
        "sessions": {},
        "sessions_calls": 0
    }));
    let ws = Workspace::discover(Some(&root)).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let now = chrono::Utc::now().to_rfc3339();
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, pid, started_at, last_checked_at, exec_mode)
         VALUES ('fresh-live', 'uf.service', 'colab', 'agy', '.', '[]', 'sleep 60', 'f.log', 'f.exit', 'running', NULL, ?1, ?1, 'colab')",
        rusqlite::params![now],
    )
    .unwrap();
    let fresh_jid = conn.last_insert_rowid();
    let fresh_cfg = colab::job_colab_config_path(&ws, fresh_jid);
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, teardown_verified)
         VALUES (?1, ?2, 'm-s-fresh-ep', ?3, 'G4', 0, 10.0, 600, 'provisioning', ?4, 0)",
        rusqlite::params![fresh_jid, format!("ps-j{fresh_jid}-fresh"), fresh_cfg.display().to_string(), now],
    )
    .unwrap();

    let rep_live = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert!(rep_live.reconciled_absent_jobs.is_empty(), "live running job must NOT be reconciled");
    let st_calls_live: u64 = serde_json::from_str::<serde_json::Value>(
        &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
    )
    .unwrap()["sessions_calls"]
        .as_u64()
        .unwrap();
    assert_eq!(st_calls_live, 1, "no dead candidates -> only initial sessions query should run");

    // Now mark job ended (`failed`) and poll again -> post-SELECT check confirms death and runs
    // the fresh authoritative `colab sessions` query (#2 + #3 = total 3)!
    conn.execute(
        "UPDATE jobs SET status = 'failed', finished_at = ?1 WHERE id = ?2",
        rusqlite::params![now, fresh_jid],
    )
    .unwrap();
    let rep_dead = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(rep_dead.reconciled_absent_jobs, vec![fresh_jid]);
    let st_calls_dead: u64 = serde_json::from_str::<serde_json::Value>(
        &std::fs::read_to_string(mock_dir.join("server_state.json")).unwrap(),
    )
    .unwrap()["sessions_calls"]
        .as_u64()
        .unwrap();
    assert_eq!(st_calls_dead, 3, "expected initial + fresh post-death sessions query");
}

#[test]
fn test_item62_first_submodule_sync_empty_cache_with_live_history_and_sync_error_in_job_log() {
    let tmp = TempDir::new().unwrap();
    let tmp_canon = tmp.path().canonicalize().unwrap();
    let sub_upstream = tmp_canon.join("sub-upstream");
    let local_repo = tmp_canon.join("local-repo");
    let remote_repo = tmp_canon.join("remote-repo");
    let local_state_dir = local_repo.join("peerswarm.state");
    let fixture_home = tmp_canon.join("fixture-home");
    let fixture_xdg_config = fixture_home.join(".config");
    std::fs::create_dir_all(&fixture_xdg_config).unwrap();

    // [I2] Assert every fixture path is strictly inside the temp dir before mutating anything.
    assert!(local_repo.starts_with(&tmp_canon));
    assert!(remote_repo.starts_with(&tmp_canon));
    assert!(local_state_dir.starts_with(&tmp_canon));
    assert!(fixture_home.starts_with(&tmp_canon));

    let run_git = |dir: &Path, args: &[&str]| -> String {
        let out = Command::new("git")
            .env("HOME", &fixture_home)
            .env("XDG_CONFIG_HOME", &fixture_xdg_config)
            .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
            .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
            .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
            .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
            .env_remove("DEEPSEEK_API_KEY")
            .env_remove("OPENROUTER_API_KEY")
            .env_remove("ANTHROPIC_API_KEY")
            .env_remove("OPENAI_API_KEY")
            .env_remove("GH_TOKEN")
            .env_remove("GITHUB_TOKEN")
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

    // 1. Create submodule upstream with historical commit A
    std::fs::create_dir_all(&sub_upstream).unwrap();
    run_git(&sub_upstream, &["init", "-b", "main"]);
    std::fs::write(sub_upstream.join("v1.txt"), "commit-A\n").unwrap();
    run_git(&sub_upstream, &["add", "."]);
    run_git(&sub_upstream, &["commit", "-m", "commit A"]);
    let sha_a = run_git(&sub_upstream, &["rev-parse", "HEAD"]);

    // 2. Create local superproject with `third_party/sub` at commit A
    std::fs::create_dir_all(&local_repo).unwrap();
    run_git(&local_repo, &["init", "-b", "dev"]);
    std::fs::write(local_repo.join(".gitignore"), "peerswarm.state/\n").unwrap();
    std::fs::write(
        local_repo.join("peerswarm.toml"),
        format!(
            r#"[project]
name = "sync62"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[resources]
order = ["maxq", "build"]

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[[remote_hosts]]
host = "maxq"
role = "worker"
remote_repo = "{}"
"#,
            remote_repo.display()
        ),
    )
    .unwrap();
    run_git(
        &local_repo,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            sub_upstream.to_str().unwrap(),
            "third_party/sub",
        ],
    );
    run_git(&local_repo, &["add", "."]);
    run_git(&local_repo, &["commit", "-m", "super A"]);

    // 3. Clone to `remote_repo` WITH `--recurse-submodules` so the remote live submodule is
    //    populated with commit A while `.git/peerswarm-submodules/` does NOT exist yet!
    run_git(
        &tmp_canon,
        &[
            "-c",
            "protocol.file.allow=always",
            "clone",
            "--recurse-submodules",
            local_repo.to_str().unwrap(),
            remote_repo.to_str().unwrap(),
        ],
    );
    std::fs::create_dir_all(remote_repo.join("peerswarm.state/work/data")).unwrap();
    std::fs::write(
        remote_repo.join("peerswarm.state/host.toml"),
        "host_role = \"worker\"\ncoordinator_host = \"raptor\"\n",
    )
    .unwrap();

    // Confirm exact Item #62 precondition: live submodule has commit A, PeerSwarm cache is ABSENT!
    assert_eq!(
        run_git(&remote_repo.join("third_party/sub"), &["rev-parse", "HEAD"]),
        sha_a
    );
    assert!(
        !remote_repo.join(".git/peerswarm-submodules").exists(),
        "peerswarm-submodules cache must not exist before attempt 1"
    );

    // 4. Add unpublished commit B on top of A inside `local_repo/third_party/sub` and update gitlink
    let local_sub = local_repo.join("third_party/sub");
    std::fs::write(local_sub.join("v2.txt"), "commit-B\n").unwrap();
    run_git(&local_sub, &["add", "."]);
    run_git(&local_sub, &["commit", "-m", "commit B on top of A"]);
    let sha_b = run_git(&local_sub, &["rev-parse", "HEAD"]);
    run_git(&local_repo, &["add", "third_party/sub"]);
    run_git(&local_repo, &["commit", "-m", "super B"]);

    let bin = bin_path();
    let mock_tmp = TempDir::new().unwrap();
    let (_mock_bin, mock_path) = setup_real_exec_mock_ssh(mock_tmp.path());

    // [I2/Review #166] Pin HOME/XDG_CONFIG_HOME/PEERSWARM_SESSION_HOME/PEERSWARM_STATE_DIR and
    // strip live & credential env vars on every CLI invocation so normal `cargo test` never reads
    // host credential sources via `redact_secrets_for_workspace`!
    let ps_cmd = |path_env: &str| -> Command {
        let mut c = Command::new(&bin);
        c.env("PATH", path_env)
            .env("HOME", &fixture_home)
            .env("PEERSWARM_SESSION_HOME", &fixture_home)
            .env("XDG_CONFIG_HOME", &fixture_xdg_config)
            .env("PEERSWARM_STATE_DIR", &local_state_dir)
            .env_remove("PEERSWARM_ROOT")
            .env_remove("PEERSWARM_PEER")
            .env_remove("PEERSWARM_REMOTE_REPO")
            .env_remove("PEERSWARM_HOST_ROLE")
            .env_remove("PEERSWARM_LOCKS_HELD")
            .env_remove("PEERSWARM_REMOTE_FENCE_ID")
            .env_remove("PEERSWARM_REMOTE_HOST")
            .env_remove("DEEPSEEK_API_KEY")
            .env_remove("OPENROUTER_API_KEY")
            .env_remove("ANTHROPIC_API_KEY")
            .env_remove("OPENAI_API_KEY")
            .env_remove("GH_TOKEN")
            .env_remove("GITHUB_TOKEN");
        c
    };

    let init_out = ps_cmd(&mock_path)
        .args(["--root", local_repo.to_str().unwrap(), "init"])
        .output()
        .unwrap();
    assert!(
        init_out.status.success(),
        "peerswarm init failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&init_out.stdout),
        String::from_utf8_lossy(&init_out.stderr)
    );
    let db_path = local_state_dir.join("work/peerswarm.db");
    assert!(db_path.canonicalize().unwrap().starts_with(&tmp_canon));

    // 5. FIRST `job run --sync` (attempt #1!) MUST succeed cleanly when live submodule has A
    //    and PeerSwarm submodule cache does not exist yet!
    let run1 = ps_cmd(&mock_path)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "first-sub-sync",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--locks",
            "maxq",
            "--sync",
            "--",
            "bash",
            "-lc",
            "test -f third_party/sub/v1.txt && test -f third_party/sub/v2.txt && git -C third_party/sub rev-parse HEAD",
        ])
        .output()
        .unwrap();
    assert!(
        run1.status.success(),
        "Item #62: FIRST submodule sync with populated live submodule + empty cache MUST succeed on attempt 1!\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&run1.stdout),
        String::from_utf8_lossy(&run1.stderr)
    );
    let j1: serde_json::Value = serde_json::from_slice(&run1.stdout).unwrap();
    let j1_id = j1["id"].as_i64().unwrap();

    let w1 = ps_cmd(&mock_path)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "job",
            "wait",
            &j1_id.to_string(),
            "--timeout",
            "30",
        ])
        .output()
        .unwrap();
    assert!(
        w1.status.success(),
        "job #1 wait failed: stdout={} stderr={}",
        String::from_utf8_lossy(&w1.stdout),
        String::from_utf8_lossy(&w1.stderr)
    );
    let l1 = ps_cmd(&mock_path)
        .args(["--root", local_repo.to_str().unwrap(), "job", "logs", &j1_id.to_string()])
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&l1.stdout).contains(&sha_b),
        "expected synced submodule HEAD {sha_b} in job #1 logs:\n{}",
        String::from_utf8_lossy(&l1.stdout)
    );
    assert!(
        remote_repo
            .join(".git/peerswarm-submodules/third_party/sub.git/HEAD")
            .is_file(),
        "submodule cache repo should now be populated"
    );

    // 6. Add commit C, simulate remote sync failures (probe failure with synthetic secrets for
    //    BOTH locked AND unlocked --sync, PLUS a bundle-transfer failure after probe succeeds!),
    //    verify `peerswarm job logs <id>` and the raw persisted log file contain the exact
    //    diagnostic with synthetic secrets REDACTED, and verify retry succeeds cleanly!
    std::fs::write(local_sub.join("v3.txt"), "commit-C\n").unwrap();
    run_git(&local_sub, &["add", "."]);
    run_git(&local_sub, &["commit", "-m", "commit C"]);
    let sha_c = run_git(&local_sub, &["rev-parse", "HEAD"]);
    run_git(&local_repo, &["add", "third_party/sub"]);
    run_git(&local_repo, &["commit", "-m", "super C"]);

    let fake_key = "sk-ant-test-FAKE1234567890";
    let fake_bearer = "fake-secret-token-xyz98765";

    let fail_bin_dir = tmp_canon.join("fail-ssh-bin");
    std::fs::create_dir_all(&fail_bin_dir).unwrap();
    let fail_ssh = fail_bin_dir.join("ssh");
    std::fs::write(
        &fail_ssh,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do\n  case \"$a\" in\n    *PEERSWARM_WORKER_COMPAT_PROBE*)\n      echo '{{\"remote_protocol_version\":1,\"features\":[\"remote_unit_v1\",\"worker_startup_verify_v1\"],\"arch\":\"x86_64\",\"host_role\":\"worker\",\"pkg_version\":\"0.1.0\",\"git_sha\":\"mock\"}}'\n      exit 0\n      ;;\n  esac\ndone\necho 'SIMULATED_REMOTE_SYNC_BOOM key={fake_key} Authorization: Bearer {fake_bearer}' >&2\nexit 42\n"
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fail_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let fail_path = format!("{}:{}", fail_bin_dir.display(), mock_path);

    for (slug, extra_args) in [
        ("sync-fail-locked", vec!["--locks", "maxq"]),
        ("sync-fail-unlocked", vec![]),
    ] {
        let mut cmd = ps_cmd(&fail_path);
        cmd.args([
            "--root",
            local_repo.to_str().unwrap(),
            "job",
            "run",
            "--name",
            slug,
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--sync",
        ]);
        for a in extra_args {
            cmd.arg(a);
        }
        cmd.args(["--", "true"]);
        let out_fail = cmd.output().unwrap();
        assert!(!out_fail.status.success(), "{slug} should fail during simulated ssh boom");

        // Look up the failed job row and verify BOTH raw log file AND `peerswarm job logs <id>`
        // contain the exact sync error WITH synthetic secrets redacted!
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let (failed_jid, failed_status, stored_log_path): (i64, String, String) = conn
            .query_row(
                "SELECT id, status, log_path FROM jobs WHERE name = ?1 ORDER BY id DESC LIMIT 1",
                rusqlite::params![slug],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(failed_status, "failed");
        assert!(!stored_log_path.is_empty(), "{slug} must record local log_path");

        let raw_log_file = local_state_dir.join("work").join(&stored_log_path);
        let raw_log_txt = std::fs::read_to_string(&raw_log_file).unwrap();
        assert!(
            raw_log_txt.contains("Git --sync failed")
                && raw_log_txt.contains("SIMULATED_REMOTE_SYNC_BOOM")
                && raw_log_txt.contains("42")
                && raw_log_txt.contains("[REDACTED]"),
            "{slug} raw log file must contain redacted diagnostic, got:\n{raw_log_txt}"
        );
        assert!(
            !raw_log_txt.contains(fake_key) && !raw_log_txt.contains(fake_bearer),
            "{slug} raw log file leaked synthetic secret!\n{raw_log_txt}"
        );

        let (ev_summary, ev_details): (String, String) = conn
            .query_row(
                "SELECT summary, COALESCE(details_json, '') FROM events WHERE kind = 'job.sync_failed' ORDER BY id DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(
            ev_summary.contains("[REDACTED]")
                && !ev_summary.contains(fake_key)
                && !ev_summary.contains(fake_bearer)
                && ev_details.contains("[REDACTED]")
                && !ev_details.contains(fake_key)
                && !ev_details.contains(fake_bearer),
            "{slug} job.sync_failed event leaked synthetic secret!\nsummary={ev_summary}\ndetails={ev_details}"
        );

        let logs_out = ps_cmd(&fail_path)
            .args([
                "--root",
                local_repo.to_str().unwrap(),
                "job",
                "logs",
                &failed_jid.to_string(),
            ])
            .output()
            .unwrap();
        assert!(logs_out.status.success());
        let log_txt = String::from_utf8_lossy(&logs_out.stdout);
        assert!(
            log_txt.contains("Git --sync failed")
                && log_txt.contains("SIMULATED_REMOTE_SYNC_BOOM")
                && log_txt.contains("42")
                && log_txt.contains("[REDACTED]")
                && !log_txt.contains(fake_key)
                && !log_txt.contains(fake_bearer),
            "{slug} job #{failed_jid} log must persist exact redacted sync diagnostic, got:\n{log_txt}"
        );
    }

    // [N2] Also verify bundle-transfer failure (probe succeeds, bundle fetch fails!) is persisted & redacted.
    let fail_bundle_dir = tmp_canon.join("fail-bundle-ssh-bin");
    std::fs::create_dir_all(&fail_bundle_dir).unwrap();
    let fail_bundle_ssh = fail_bundle_dir.join("ssh");
    let real_mock_ssh = mock_tmp.path().join("bin/ssh");
    std::fs::write(
        &fail_bundle_ssh,
        format!(
            "#!/bin/sh\nfor a in \"$@\"; do\n  case \"$a\" in\n    *ps-sync-XXXXXX.bundle*)\n      echo 'SIMULATED_BUNDLE_FETCH_FAIL key={fake_key}' >&2\n      exit 43\n      ;;\n  esac\ndone\nexec '{}' \"$@\"\n",
            real_mock_ssh.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fail_bundle_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let fail_bundle_path = format!("{}:{}", fail_bundle_dir.display(), mock_path);
    let out_bundle_fail = ps_cmd(&fail_bundle_path)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "sync-fail-bundle",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--sync",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        !out_bundle_fail.status.success(),
        "bundle fetch failure should fail job run --sync"
    );
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let bundle_jid: i64 = conn
            .query_row(
                "SELECT id FROM jobs WHERE name = 'sync-fail-bundle' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let logs_out = ps_cmd(&fail_bundle_path)
            .args([
                "--root",
                local_repo.to_str().unwrap(),
                "job",
                "logs",
                &bundle_jid.to_string(),
            ])
            .output()
            .unwrap();
        assert!(logs_out.status.success());
        let log_txt = String::from_utf8_lossy(&logs_out.stdout);
        assert!(
            log_txt.contains("remote bundle fetch failed")
                && log_txt.contains("SIMULATED_BUNDLE_FETCH_FAIL")
                && log_txt.contains("43")
                && log_txt.contains("[REDACTED")
                && !log_txt.contains(fake_key),
            "bundle fetch failure must persist redacted diagnostic in job logs, got:\n{log_txt}"
        );
    }

    // 7. Retry sync with working SSH -> succeeds cleanly and checks out commit C!
    let run_retry = ps_cmd(&mock_path)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "sync-retry-ok",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            local_repo.to_str().unwrap(),
            "--locks",
            "maxq",
            "--sync",
            "--",
            "bash",
            "-lc",
            "test -f third_party/sub/v3.txt && git -C third_party/sub rev-parse HEAD",
        ])
        .output()
        .unwrap();
    assert!(
        run_retry.status.success(),
        "retry sync failed: {}",
        String::from_utf8_lossy(&run_retry.stderr)
    );
    let jr_id = serde_json::from_slice::<serde_json::Value>(&run_retry.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let wr = ps_cmd(&mock_path)
        .args([
            "--root",
            local_repo.to_str().unwrap(),
            "job",
            "wait",
            &jr_id.to_string(),
            "--timeout",
            "30",
        ])
        .output()
        .unwrap();
    assert!(wr.status.success());
    let lr = ps_cmd(&mock_path)
        .args(["--root", local_repo.to_str().unwrap(), "job", "logs", &jr_id.to_string()])
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&lr.stdout).contains(&sha_c),
        "expected synced submodule HEAD {sha_c} in retry logs:\n{}",
        String::from_utf8_lossy(&lr.stdout)
    );
}

#[test]
fn test_tmux_isolation_fake_wrapper_enforces_scratch_socket_and_production_ignores_env() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let bin = bin_path();

    // Recording fake `tmux` wrapper placed FIRST on PATH: logs every invocation's argv + TMUX/TMUX_TMPDIR
    // so we NEVER contact the real or default tmux server while verifying every isolation contract!
    let fake_tmp = TempDir::new().unwrap();
    let fake_bin = fake_tmp.path().join("bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    let log_file = fake_tmp.path().join("tmux-calls.log");
    let fake_tmux = fake_bin.join("tmux");
    std::fs::write(
        &fake_tmux,
        format!(
            r#"#!/bin/sh
LOG={log}
printf 'TMUX=%s|TMUX_TMPDIR=%s|ARGS=%s\n' "${{TMUX-}}" "${{TMUX_TMPDIR-}}" "$*" >> "$LOG"
# Handle -V cleanly if ever checked
if [ "${{1-}}" = "-V" ]; then
    echo "tmux 3.4-fake"
    exit 0
fi
exit 0
"#,
            log = tmux::shell_quote(&log_file.display().to_string())
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_tmux, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
    let fake_path = format!("{}:{orig_path}", fake_bin.display());

    // 1. Valid test isolation: EVERY server-contacting CLI command (`status`, `stop`, `attach`,
    //    `account switch`, and `serve` collector!) MUST pass `-S <exact_scratch_sock>` AND strip
    //    `TMUX` & `TMUX_TMPDIR` (even when poisoned in parent env!).
    let scratch_guard = tmux::ScopedTestTmuxSocket::new().unwrap();
    let expected_prefix = format!(
        "TMUX=|TMUX_TMPDIR=|ARGS=-S {} ",
        scratch_guard.socket_path().display()
    );

    let run_isolated = |args: &[&str]| {
        let mut cmd = Command::new(&bin);
        cmd.env("PATH", &fake_path)
            .env("PEERSWARM_STATE_DIR", &ws.state_dir)
            .env_remove("PEERSWARM_ROOT")
            .env_remove("PEERSWARM_HOST_ROLE")
            .env("TMUX", "/tmp/tmux-9999/default,1234,0")
            .env("TMUX_TMPDIR", "/tmp/poison-tmux-dir")
            .env("PEERSWARM_TMUX_SOCKET", "/tmp/tmux-9999/default");
        scratch_guard.configure_child_cmd(&mut cmd);
        cmd.arg("--root").arg(&root).args(args);
        cmd.output().unwrap()
    };

    let _ = run_isolated(&["status"]);
    let _ = run_isolated(&["stop"]);
    let _ = run_isolated(&["attach"]);

    // Also run `peerswarm serve` briefly with our scratch socket configured and verify collector probes
    let mut serve_cmd = Command::new(&bin);
    serve_cmd
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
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
        .stderr(std::process::Stdio::null());
    scratch_guard.configure_child_cmd(&mut serve_cmd);
    let mut serve_guard = ChildGroupGuard::spawn(&mut serve_cmd);
    thread::sleep(Duration::from_millis(600));
    serve_guard.terminate_and_wait();

    let logged = std::fs::read_to_string(&log_file).unwrap_or_default();
    let lines: Vec<&str> = logged.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        !lines.is_empty(),
        "expected fake tmux wrapper to record server calls under valid test isolation"
    );
    for line in &lines {
        if line.contains("|ARGS=-V") {
            continue;
        }
        assert!(
            line.starts_with(&expected_prefix),
            "EVERY tmux server call under test isolation MUST use `-S <scratch>` and strip TMUX/TMUX_TMPDIR!\nexpected prefix: {expected_prefix}\ngot: {line}"
        );
    }

    // 2. Pre-launch strict refusal: invalid/missing sockets under `PEERSWARM_TEST_TMUX_ISOLATION=1`
    //    MUST refuse BEFORE spawning `tmux` (0 calls added to fake-tmux log!).
    #[cfg(unix)]
    let uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let uid = 0u32;
    let default_sock = format!("/tmp/tmux-{uid}/default");
    let other_tmp = TempDir::new().unwrap();
    let outside_sock = other_tmp.path().canonicalize().unwrap().join("outside.sock");
    let inherited_sock = scratch_guard.root_dir().join("inherited.sock");
    let traversal_sock = format!("{}/../escape.sock", scratch_guard.root_dir().display());

    let bad_cases: Vec<(&str, Option<&str>, Option<&str>, Option<String>)> = vec![
        ("missing_both", None, None, None),
        ("empty_sock", Some(""), Some(scratch_guard.root_dir().to_str().unwrap()), None),
        ("whitespace_sock", Some("   "), Some(scratch_guard.root_dir().to_str().unwrap()), None),
        ("relative_sock", Some("./rel.sock"), Some(scratch_guard.root_dir().to_str().unwrap()), None),
        (
            "traversal_sock",
            Some(&traversal_sock),
            Some(scratch_guard.root_dir().to_str().unwrap()),
            None,
        ),
        ("default_sock", Some(&default_sock), Some(scratch_guard.root_dir().to_str().unwrap()), None),
        (
            "outside_root",
            Some(outside_sock.to_str().unwrap()),
            Some(scratch_guard.root_dir().to_str().unwrap()),
            None,
        ),
        (
            "shared_tmp_root",
            Some("/tmp/ps-bad.sock"),
            Some("/tmp"),
            None,
        ),
        (
            "matches_inherited_tmux",
            Some(inherited_sock.to_str().unwrap()),
            Some(scratch_guard.root_dir().to_str().unwrap()),
            Some(format!("{},1234,0", inherited_sock.display())),
        ),
    ];

    for (label, sock_opt, root_opt, inh_tmux) in bad_cases {
        let _ = std::fs::remove_file(&log_file);
        let mut cmd = Command::new(&bin);
        cmd.env("PATH", &fake_path)
            .env("PEERSWARM_STATE_DIR", &ws.state_dir)
            .env_remove("PEERSWARM_ROOT")
            .env_remove("PEERSWARM_HOST_ROLE")
            .env(tmux::ENV_TEST_TMUX_ISOLATION, "1")
            .env_remove(tmux::ENV_TEST_TMUX_SOCKET)
            .env_remove(tmux::ENV_TEST_TMUX_ROOT)
            .env_remove("TMUX")
            .env_remove("TMUX_TMPDIR");
        if let Some(s) = sock_opt {
            cmd.env(tmux::ENV_TEST_TMUX_SOCKET, s);
        }
        if let Some(r) = root_opt {
            cmd.env(tmux::ENV_TEST_TMUX_ROOT, r);
        }
        if let Some(t) = inh_tmux {
            cmd.env("TMUX", t);
        }
        let out = cmd
            .args(["--root", root.to_str().unwrap(), "attach"])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "case '{label}' must fail closed on `attach`"
        );
        let calls_after = std::fs::read_to_string(&log_file).unwrap_or_default();
        assert!(
            calls_after.trim().is_empty(),
            "case '{label}' MUST refuse BEFORE spawning tmux! logged:\n{calls_after}"
        );
    }

    // 3. Production safety (I6): with `PEERSWARM_TEST_TMUX_ISOLATION` UNSET, stray
    //    `PEERSWARM_TMUX_SOCKET` and `PEERSWARM_TEST_TMUX_SOCKET` env vars are COMPLETELY IGNORED!
    let _ = std::fs::remove_file(&log_file);
    let prod_out = Command::new(&bin)
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
        .env_remove(tmux::ENV_TEST_TMUX_ISOLATION)
        .env("PEERSWARM_TMUX_SOCKET", "/tmp/stray-legacy.sock")
        .env(tmux::ENV_TEST_TMUX_ROOT, scratch_guard.root_dir())
        .env(tmux::ENV_TEST_TMUX_SOCKET, scratch_guard.socket_path())
        .env_remove("TMUX")
        .env_remove("TMUX_TMPDIR")
        .args(["--root", root.to_str().unwrap(), "attach"])
        .output()
        .unwrap();
    assert!(
        prod_out.status.success(),
        "production attach against fake tmux should succeed: {}",
        String::from_utf8_lossy(&prod_out.stderr)
    );
    let prod_log = std::fs::read_to_string(&log_file).unwrap_or_default();
    assert!(
        !prod_log.trim().is_empty() && !prod_log.contains("-S "),
        "production binary MUST ignore PEERSWARM_TMUX_SOCKET and PEERSWARM_TEST_TMUX_SOCKET! got:\n{prod_log}"
    );
}

#[test]
fn test_tmux_isolation_ordinary_children_send_mail_and_generated_job_script_never_leak() {
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let bin = bin_path();

    // Recording fake `tmux` + fake `systemctl` + clean-env (`env -i`) fake `systemd-run` on PATH.
    let fake_tmp = TempDir::new().unwrap();
    let fake_bin = fake_tmp.path().join("bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    let tmux_log = fake_tmp.path().join("tmux-calls.log");
    let srun_log = fake_tmp.path().join("systemd-run-args.log");

    let fake_tmux = fake_bin.join("tmux");
    std::fs::write(
        &fake_tmux,
        format!(
            r#"#!/bin/sh
LOG={log}
printf 'TMUX=%s|TMUX_TMPDIR=%s|ISO=%s|ARGS=%s\n' "${{TMUX-}}" "${{TMUX_TMPDIR-}}" "${{PEERSWARM_TEST_TMUX_ISOLATION-}}" "$*" >> "$LOG"
if [ "${{1-}}" = "-V" ]; then
    echo "tmux 3.4-fake"
    exit 0
fi
exit 0
"#,
            log = tmux::shell_quote(&tmux_log.display().to_string())
        ),
    )
    .unwrap();

    let fake_systemctl = fake_bin.join("systemctl");
    std::fs::write(
        &fake_systemctl,
        r#"#!/bin/sh
if [ "${1-}" = "--user" ] && [ "${2-}" = "is-system-running" ]; then
    echo "running"
    exit 0
fi
if [ "${1-}" = "--user" ] && [ "${2-}" = "show" ]; then
    echo "0"
    exit 0
fi
exit 0
"#,
    )
    .unwrap();

    // Fake `systemd-run`: logs args, strips ALL inherited env (`env -i`) keeping ONLY explicit
    // `--setenv=K=V` flags (matching real `systemd --user`!), and executes the runner script.
    let fake_srun = fake_bin.join("systemd-run");
    std::fs::write(
        &fake_srun,
        format!(
            r#"#!/usr/bin/env bash
set -uo pipefail
printf '%s\n' "$*" >> {srun_log}
ENV_ARGS=()
WORKDIR=""
SCRIPT=""
for arg in "$@"; do
    case "$arg" in
        --setenv=*)
            ENV_ARGS+=("${{arg#--setenv=}}")
            ;;
        --working-directory=*)
            WORKDIR="${{arg#--working-directory=}}"
            ;;
        --*|-*)
            ;;
        *)
            SCRIPT="$arg"
            ;;
    esac
done
if [ -n "$WORKDIR" ]; then
    cd "$WORKDIR" || exit 1
fi
env -i "${{ENV_ARGS[@]}}" /usr/bin/env bash "$SCRIPT" >/dev/null 2>&1 || true
exit 0
"#,
            srun_log = tmux::shell_quote(&srun_log.display().to_string())
        ),
    )
    .unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for f in [&fake_tmux, &fake_systemctl, &fake_srun] {
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
    let fake_path = format!("{}:{orig_path}", fake_bin.display());

    // Part A (B1): Ordinary child CLI commands (`mail send` -> src/mail.rs:149, `status`) with NO
    // explicit isolation helper MUST inherit `PEERSWARM_TEST_TMUX_ISOLATION=1` from `.init_array`
    // and make ZERO calls to tmux!
    let mail_out = Command::new(&bin)
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args([
            "--root",
            root.to_str().unwrap(),
            "mail",
            "send",
            "--from",
            "agy",
            "--to",
            "claude",
            "--subject",
            "ordinary-child-check",
            "--body",
            "must not reach default tmux",
        ])
        .output()
        .unwrap();
    assert!(
        mail_out.status.success(),
        "ordinary `mail send` failed: {}",
        String::from_utf8_lossy(&mail_out.stderr)
    );
    let status_out = Command::new(&bin)
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args(["--root", root.to_str().unwrap(), "status"])
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let calls_a = std::fs::read_to_string(&tmux_log).unwrap_or_default();
    assert!(
        calls_a.trim().is_empty(),
        "B1: ordinary child commands without scratch socket MUST make 0 tmux calls! got:\n{calls_a}"
    );

    // Part B (B1 + I4): Ordinary `mail send` + `status` WITH a configured scratch socket AND
    // poisoned `TMUX`/`TMUX_TMPDIR` set AFTER `configure_child_cmd` -> EVERY recorded tmux call
    // MUST strip TMUX/TMUX_TMPDIR and pass `-S <exact_scratch_sock>`!
    let scratch_guard = tmux::ScopedTestTmuxSocket::new().unwrap();
    let expected_prefix = format!(
        "TMUX=|TMUX_TMPDIR=|ISO=1|ARGS=-S {} ",
        scratch_guard.socket_path().display()
    );
    let mut mail_scoped = Command::new(&bin);
    mail_scoped
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE");
    scratch_guard.configure_child_cmd(&mut mail_scoped);
    // Intentionally inject poisoned TMUX/TMUX_TMPDIR AFTER `configure_child_cmd` so we prove
    // `build_tmux_command()` strips them itself!
    mail_scoped
        .env("TMUX", "/tmp/tmux-9999/default,1234,0")
        .env("TMUX_TMPDIR", "/tmp/poison-tmux-dir")
        .args([
            "--root",
            root.to_str().unwrap(),
            "mail",
            "send",
            "--from",
            "agy",
            "--to",
            "claude",
            "--subject",
            "scoped-mail-probe",
            "--body",
            "probe must hit scratch socket only",
        ]);
    let out_b = mail_scoped.output().unwrap();
    assert!(
        out_b.status.success(),
        "scoped `mail send` failed: {}",
        String::from_utf8_lossy(&out_b.stderr)
    );
    let calls_b = std::fs::read_to_string(&tmux_log).unwrap_or_default();
    let lines_b: Vec<&str> = calls_b.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        !lines_b.is_empty(),
        "scoped `mail send` should invoke fake tmux via probe_peer_health (src/mail.rs:149)"
    );
    for line in &lines_b {
        assert!(
            line.starts_with(&expected_prefix),
            "every tmux call from `mail send` must use `-S <scratch>` and strip TMUX/TMUX_TMPDIR!\nexpected: {expected_prefix}\ngot: {line}"
        );
    }

    // Part C (B1 part 2): Generated systemd job failing (`false`) -> triggers `job _finish` ->
    // sends failure alert mail to master (`src/mail.rs:149`) inside a clean `env -i` systemd unit!
    // C1: Inherited block-only isolation (no scratch socket) -> 0 tmux calls!
    let _ = std::fs::remove_file(&tmux_log);
    let _ = std::fs::remove_file(&srun_log);
    let job_c1 = Command::new(&bin)
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "fail-mail-block",
            "--peer",
            "claude",
            "--",
            "false",
        ])
        .output()
        .unwrap();
    assert!(
        job_c1.status.success(),
        "job run C1 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&job_c1.stdout),
        String::from_utf8_lossy(&job_c1.stderr)
    );
    let srun_c1 = std::fs::read_to_string(&srun_log).unwrap_or_default();
    assert!(
        srun_c1.contains("--setenv=PEERSWARM_TEST_TMUX_ISOLATION=1"),
        "systemd-run must forward PEERSWARM_TEST_TMUX_ISOLATION=1 when isolation is active; got:\n{srun_c1}"
    );
    let calls_c1 = std::fs::read_to_string(&tmux_log).unwrap_or_default();
    assert!(
        calls_c1.trim().is_empty(),
        "B1: failed generated job under block-only isolation MUST make 0 tmux calls! got:\n{calls_c1}"
    );

    // C2: Generated systemd job WITH configured scratch socket -> forwards ROOT/SOCKET too, and
    // EVERY tmux call from `job _finish` alert mail uses `-S <exact_scratch_sock>`!
    let _ = std::fs::remove_file(&tmux_log);
    let _ = std::fs::remove_file(&srun_log);
    let mut job_c2_cmd = Command::new(&bin);
    job_c2_cmd
        .env("PATH", &fake_path)
        .env("PEERSWARM_STATE_DIR", &ws.state_dir)
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_HOST_ROLE");
    scratch_guard.configure_child_cmd(&mut job_c2_cmd);
    job_c2_cmd.args([
        "--root",
        root.to_str().unwrap(),
        "job",
        "run",
        "--name",
        "fail-mail-scoped",
        "--peer",
        "claude",
        "--",
        "false",
    ]);
    let job_c2 = job_c2_cmd.output().unwrap();
    assert!(
        job_c2.status.success(),
        "job run C2 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&job_c2.stdout),
        String::from_utf8_lossy(&job_c2.stderr)
    );
    let srun_c2 = std::fs::read_to_string(&srun_log).unwrap_or_default();
    assert!(
        srun_c2.contains("--setenv=PEERSWARM_TEST_TMUX_ISOLATION=1")
            && srun_c2.contains(&format!(
                "--setenv=PEERSWARM_TEST_TMUX_SOCKET={}",
                scratch_guard.socket_path().display()
            )),
        "systemd-run must forward scratch socket env when active; got:\n{srun_c2}"
    );
    let calls_c2 = std::fs::read_to_string(&tmux_log).unwrap_or_default();
    let lines_c2: Vec<&str> = calls_c2.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        !lines_c2.is_empty(),
        "failed job `_finish` alert mail should invoke fake tmux via probe_peer_health"
    );
    for line in &lines_c2 {
        assert!(
            line.starts_with(&expected_prefix),
            "every tmux call from generated job `_finish` must use `-S <scratch>`!\nexpected: {expected_prefix}\ngot: {line}"
        );
    }

    // Part D (I1): Refuse `PEERSWARM_TEST_TMUX_ISOLATION=1` on a non-private (mode 0755) workspace
    // BEFORE opening or creating `peerswarm.db`!
    let non_private_dir = PathBuf::from(format!(
        "/tmp/ps-i1-nonprivate-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    struct CleanupDir(PathBuf);
    impl Drop for CleanupDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup_np = CleanupDir(non_private_dir.clone());
    std::fs::create_dir_all(&non_private_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&non_private_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::write(
        non_private_dir.join("peerswarm.toml"),
        "[project]\nname = \"realish\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
    )
    .unwrap();
    let _ = std::fs::remove_file(&tmux_log);
    let out_i1 = Command::new(&bin)
        .env("PATH", &fake_path)
        .env(tmux::ENV_TEST_TMUX_ISOLATION, "1")
        .env_remove("PEERSWARM_ROOT")
        .env_remove("PEERSWARM_STATE_DIR")
        .env_remove("PEERSWARM_HOST_ROLE")
        .args(["--root", non_private_dir.to_str().unwrap(), "stop"])
        .output()
        .unwrap();
    assert!(
        !out_i1.status.success(),
        "I1: `stop` with PEERSWARM_TEST_TMUX_ISOLATION=1 on non-private workspace MUST fail!"
    );
    let err_i1 = String::from_utf8_lossy(&out_i1.stderr);
    assert!(
        err_i1.contains("non-test workspace") && err_i1.contains("PEERSWARM_TEST_TMUX_ISOLATION"),
        "expected clear I1 refusal error, got:\n{err_i1}"
    );
    assert!(
        !non_private_dir.join("peerswarm.state/work/peerswarm.db").exists(),
        "I1: MUST fail closed BEFORE opening/creating peerswarm.db!"
    );
    let calls_i1 = std::fs::read_to_string(&tmux_log).unwrap_or_default();
    assert!(
        calls_i1.trim().is_empty(),
        "I1 refusal must not spawn tmux; got:\n{calls_i1}"
    );
}

#[test]
fn test_intake_mappings_prevent_duplicate_gh_import_and_sync() {
    use peerswarm::github_intake::{self, ThreadWorkItemAction, ThreadWorkItemRequest};
    use std::os::unix::fs::PermissionsExt;

    let (_tmp, root) = setup_temp_repo();
    let cfg_path = root.join("peerswarm.toml");
    let cfg = std::fs::read_to_string(&cfg_path).unwrap().replace(
        "[github]\nenabled = false",
        "[github]\nenabled = true\nrepo = \"demo/project\"\nissue_kinds = [\"feature\"]",
    );
    std::fs::write(&cfg_path, cfg).unwrap();
    let ws = Workspace::discover(Some(&root)).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    for (repo, num) in [("DEMO/PROJECT", 12), ("demo/project", 13), ("other/repo", 14), ("other/repo", 16)] {
        conn.execute(
            "INSERT INTO gh_intake(repo,feed,remote_id,number,kind,author_role,title,body,url,state,
             created_at,updated_at,observed_at,revision)
             VALUES(?1,'issues',?2,?3,'issue','contributor','Remote fixture','Untrusted remote body',
             'https://github.com/demo/project/issues/12','open','2026-11-30T00:00:00Z',
             '2026-11-30T00:00:00Z','2026-11-30T00:00:00Z','r1')",
            rusqlite::params![repo, format!("i{num}"), num],
        ).unwrap();
    }
    let make_item = |title: &str| pm::create_item(&conn, pm::CreateItemInput {
        title, body: "Local body", kind: "feature", priority: "p2", tier: "standard",
        milestone: None, parent_id: None, owner_peer: None, created_by: "operator",
        branch: None, labels: "", gh_issue_number: None, gh_pr_number: None,
    }).unwrap().id;
    let linked = make_item("Primary-linked");
    let foreign = make_item("Foreign-linked");
    let control = make_item("Ordinary control");
    let mut request = |repo: &str, number: i64, action: ThreadWorkItemAction| {
        let through = github_intake::thread_payload(&conn, &ws.config.github, repo, number, 10, 0)
            .unwrap()["through"].as_i64().unwrap();
        github_intake::request_thread_work_item(&mut conn, &ws.config.github, &[],
            ThreadWorkItemRequest { repo: repo.into(), number, through, action })
            .unwrap()
    };
    let local = request("DEMO/PROJECT", 12, ThreadWorkItemAction::Create {
        title: "Local-only".into(), body: "Private local instructions".into(),
        kind: Some("feature".into()), priority: None, owner_peer: None,
    }).work_item.id;
    request("demo/project", 13, ThreadWorkItemAction::Link { item_id: linked });
    request("other/repo", 14, ThreadWorkItemAction::Link { item_id: foreign });
    // A foreign-repo creation has no primary-repo mapping and therefore
    // independently exercises the created_local automatic mirror exclusion.
    let local_foreign = request("other/repo", 16, ThreadWorkItemAction::Create {
        title: "Foreign local-only".into(), body: "Private foreign-thread task".into(),
        kind: Some("feature".into()), priority: None, owner_peer: None,
    }).work_item.id;
    conn.execute("UPDATE items SET title='Updated local-only', status='in_progress' WHERE id=?1", [local]).unwrap();
    conn.execute("UPDATE items SET title='Updated foreign local-only', status='in_progress' WHERE id=?1", [local_foreign]).unwrap();

    let fake_bin = root.join("fake-bin");
    std::fs::create_dir(&fake_bin).unwrap();
    let fake_gh = fake_bin.join("gh");
    let log = root.join("fake-gh.log");
    // PATH contains ONLY our fixture; no actual GitHub call is possible.
    std::fs::write(&fake_gh, r#"#!/bin/sh
printf '%s\n' "$*" >> "$GH_FIXTURE_LOG"
case "$1 $2" in
  'api repos/demo/project/milestones?state=all&per_page=100'|'api repos/demo/project/milestones?state=open&per_page=100') printf '[]\n';;
  'issue create')
    case "$*" in
      *'Ordinary control'*) printf 'https://github.com/demo/project/issues/900\n';;
      *'Foreign-linked'*) printf 'https://github.com/demo/project/issues/901\n';;
      *) exit 7;;
    esac;;
  'issue list') printf '[{"number":12,"title":"Duplicate local","body":"Untrusted remote body"},{"number":13,"title":"Duplicate linked","body":"Untrusted remote body"},{"number":15,"title":"Unmapped control","body":"Imported normally"}]\n';;
  *) exit 8;;
esac
"#).unwrap();
    std::fs::set_permissions(&fake_gh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let cli = |action: &str| {
        let out = Command::new(bin_path()).env_clear().env("HOME", &root)
          .env(tmux::ENV_TEST_TMUX_ISOLATION, "1")
          .env("PATH", &fake_bin).env("GH_FIXTURE_LOG", &log)
          .current_dir(&root).arg("--root").arg(&root).args(["gh",action]).output().unwrap();
        assert!(out.status.success(), "{action}: {}", String::from_utf8_lossy(&out.stderr));
    };
    cli("sync");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().filter(|s| s.starts_with("issue create ")).count(), 2);
    assert!(!calls.contains("Updated local-only") && !calls.contains("Primary-linked"));
    assert!(!calls.contains("Updated foreign local-only"));
    assert_eq!(pm::get_item(&conn, local).unwrap().gh_issue_number, None);
    assert_eq!(pm::get_item(&conn, local_foreign).unwrap().gh_issue_number, None);
    assert_eq!(pm::get_item(&conn, linked).unwrap().gh_issue_number, None);
    assert_eq!(pm::get_item(&conn, control).unwrap().gh_issue_number, Some(900));
    assert_eq!(pm::get_item(&conn, foreign).unwrap().gh_issue_number, Some(901));
    cli("import");
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM items WHERE gh_issue_number IN (12,13)", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM items WHERE gh_issue_number=15", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM items", [], |r| r.get::<_, i64>(0)).unwrap(), 6);
}

#[test]
fn test_item71_worktree_remove_submodule_and_nested_submodule_safety() {
    let tmp = TempDir::new().unwrap();
    let tmp_canon = tmp.path().canonicalize().unwrap();
    let fixture_home = tmp_canon.join("fixture-home");
    std::fs::create_dir_all(&fixture_home).unwrap();

    let inner_upstream = tmp_canon.join("inner-upstream");
    let outer_upstream = tmp_canon.join("outer-upstream");
    let root = tmp_canon.join("super-repo");

    let run_git = |dir: &Path, args: &[&str]| -> String {
        let out = Command::new("git")
            .env("HOME", &fixture_home)
            .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
            .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
            .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
            .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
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

    // 1. Build nested inner submodule upstream
    std::fs::create_dir_all(&inner_upstream).unwrap();
    run_git(&inner_upstream, &["init", "-b", "main"]);
    std::fs::write(inner_upstream.join("inner.txt"), "inner-v1\n").unwrap();
    run_git(&inner_upstream, &["add", "."]);
    run_git(&inner_upstream, &["commit", "-m", "inner v1"]);

    // 2. Build outer submodule upstream containing nested submodule `inner` + `.gitignore`
    std::fs::create_dir_all(&outer_upstream).unwrap();
    run_git(&outer_upstream, &["init", "-b", "main"]);
    std::fs::write(outer_upstream.join(".gitignore"), "*.ignored\n").unwrap();
    std::fs::write(outer_upstream.join("outer.txt"), "outer-v1\n").unwrap();
    run_git(
        &outer_upstream,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            inner_upstream.to_str().unwrap(),
            "inner",
        ],
    );
    run_git(&outer_upstream, &["add", "."]);
    run_git(&outer_upstream, &["commit", "-m", "outer v1 with nested inner"]);

    // 3. Build superproject containing submodule `third_party/outer` (which contains nested `inner`)
    std::fs::create_dir_all(&root).unwrap();
    run_git(&root, &["init", "-b", "dev"]);
    std::fs::write(root.join(".gitignore"), "peerswarm.state/\n").unwrap();
    std::fs::write(
        root.join("peerswarm.toml"),
        r#"[project]
name = "wt71"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
"#,
    )
    .unwrap();
    run_git(
        &root,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            outer_upstream.to_str().unwrap(),
            "third_party/outer",
        ],
    );
    run_git(&root, &["add", "."]);
    run_git(&root, &["commit", "-m", "super v1"]);
    run_git(
        &root,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "update",
            "--init",
            "--recursive",
        ],
    );

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, false).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // Helper: create a managed task worktree with initialized submodule + nested submodule
    let make_wt = |slug: &str| -> PathBuf {
        let wt = state::create_task_worktree(&ws, &conn, "claude", slug, None, None, None, true)
            .unwrap();
        let wt_path = PathBuf::from(&wt.path);
        run_git(
            &wt_path,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "update",
                "--init",
                "--recursive",
            ],
        );
        assert!(wt_path.join("third_party/outer/outer.txt").is_file());
        assert!(wt_path.join("third_party/outer/inner/inner.txt").is_file());
        wt_path
    };

    // Guard check: paths outside `peers/<peer>/tasks/<task>` MUST be refused even with `--force`!
    for forbidden in [
        root.display().to_string(),
        ws.peer_main_worktree("agy").display().to_string(),
        ws.peer_tasks_dir("claude").display().to_string(),
        tmp_canon.join("outer-upstream").display().to_string(),
    ] {
        let err = state::remove_worktree(&ws, &conn, &forbidden, true)
            .expect_err("must refuse removing path outside managed peers/<peer>/tasks/<task>");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("refusing to remove"),
            "unexpected forbidden-path error for {forbidden}: {msg}"
        );
    }

    let wt_path = make_wt("sub-guard");
    let outer_dir = wt_path.join("third_party/outer");
    let inner_dir = outer_dir.join("inner");

    // (a) Modified tracked file inside submodule -> REFUSED, file preserved!
    std::fs::write(outer_dir.join("outer.txt"), "edited-uncommitted\n").unwrap();
    let err_a = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(a) modified tracked file inside submodule MUST be refused");
    let msg_a = format!("{err_a:#}");
    assert!(
        msg_a.contains("third_party/outer") && msg_a.contains("modified"),
        "(a) expected submodule name + modified in error, got: {msg_a}"
    );
    assert_eq!(
        std::fs::read_to_string(outer_dir.join("outer.txt")).unwrap(),
        "edited-uncommitted\n",
        "(a) modified submodule file must be preserved"
    );

    // (b) Staged change inside submodule -> REFUSED!
    run_git(&outer_dir, &["add", "outer.txt"]);
    let err_b = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(b) staged change inside submodule MUST be refused");
    let msg_b = format!("{err_b:#}");
    assert!(
        msg_b.contains("third_party/outer") && msg_b.contains("staged"),
        "(b) expected submodule name + staged in error, got: {msg_b}"
    );
    run_git(&outer_dir, &["reset", "--hard", "HEAD"]);

    // (c) Untracked file inside submodule -> REFUSED, file preserved!
    let untracked = outer_dir.join("scratch-notes.txt");
    std::fs::write(&untracked, "keep-me\n").unwrap();
    let err_c = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(c) untracked file inside submodule MUST be refused");
    let msg_c = format!("{err_c:#}");
    assert!(
        msg_c.contains("third_party/outer") && msg_c.contains("untracked"),
        "(c) expected submodule name + untracked in error, got: {msg_c}"
    );
    assert!(untracked.is_file(), "(c) untracked file must be preserved");
    std::fs::remove_file(&untracked).unwrap();

    // (d) Stash inside submodule -> REFUSED, stash preserved!
    std::fs::write(outer_dir.join("outer.txt"), "stashed-work\n").unwrap();
    run_git(&outer_dir, &["stash", "push", "-m", "wip-sub-stash"]);
    let err_d = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(d) stash inside submodule MUST be refused");
    let msg_d = format!("{err_d:#}");
    assert!(
        msg_d.contains("third_party/outer") && msg_d.contains("stash"),
        "(d) expected submodule name + stash in error, got: {msg_d}"
    );
    assert!(
        !run_git(&outer_dir, &["stash", "list"]).is_empty(),
        "(d) submodule stash must remain intact"
    );
    run_git(&outer_dir, &["stash", "drop"]);

    // (e) Local-only commit inside submodule -> REFUSED (both before AND after superproject commit)!
    let orig_outer_sha = run_git(&outer_dir, &["rev-parse", "HEAD"]);
    std::fs::write(outer_dir.join("local_only.txt"), "unpushed-commit\n").unwrap();
    run_git(&outer_dir, &["add", "local_only.txt"]);
    run_git(&outer_dir, &["commit", "-m", "local-only submodule commit"]);
    let err_e1 = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(e1) local-only submodule commit MUST be refused");
    let msg_e1 = format!("{err_e1:#}");
    assert!(
        msg_e1.contains("third_party/outer") && msg_e1.contains("commit"),
        "(e1) expected submodule name + commit in error, got: {msg_e1}"
    );
    // Even if committed in the parent worktree (so HEAD == parent gitlink!), the submodule commit
    // still exists ONLY in this worktree's private gitdir and MUST still be refused!
    run_git(&wt_path, &["add", "third_party/outer"]);
    run_git(&wt_path, &["commit", "-m", "record unpushed submodule commit"]);
    let err_e2 = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(e2) unpushed submodule commit even after parent commit MUST be refused");
    let msg_e2 = format!("{err_e2:#}");
    assert!(
        msg_e2.contains("third_party/outer") && msg_e2.contains("local-only commit"),
        "(e2) expected local-only commit error, got: {msg_e2}"
    );
    // Restore superproject + submodule back to clean upstream commit
    run_git(&wt_path, &["reset", "--hard", "HEAD~1"]);
    run_git(&outer_dir, &["checkout", "--detach", &orig_outer_sha]);

    // (e3 - Review #175 B1) Private local branch tip inside submodule (even when HEAD is back at
    // upstream!) MUST be refused because the submodule gitdir is deleted with the worktree!
    run_git(&outer_dir, &["checkout", "-b", "private-sub-branch"]);
    std::fs::write(outer_dir.join("branch_only.txt"), "private-branch\n").unwrap();
    run_git(&outer_dir, &["add", "branch_only.txt"]);
    run_git(&outer_dir, &["commit", "-m", "private submodule branch tip"]);
    run_git(&outer_dir, &["checkout", "--detach", &orig_outer_sha]);
    let err_e3 = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(e3) private submodule branch tip MUST be refused even when HEAD is clean");
    let msg_e3 = format!("{err_e3:#}");
    assert!(
        msg_e3.contains("third_party/outer") && msg_e3.contains("local-only commit"),
        "(e3) expected private branch refusal, got: {msg_e3}"
    );
    // (e4 - Review #175 B1) Private local tag inside submodule (no branch, HEAD back at upstream!)
    // MUST NOT be treated as external retention — MUST be refused!
    run_git(&outer_dir, &["tag", "private-sub-tag", "private-sub-branch"]);
    run_git(&outer_dir, &["branch", "-D", "private-sub-branch"]);
    let err_e4 = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(e4) private submodule tag MUST NOT count as external retention");
    let msg_e4 = format!("{err_e4:#}");
    assert!(
        msg_e4.contains("third_party/outer") && msg_e4.contains("local-only commit"),
        "(e4) expected private tag refusal, got: {msg_e4}"
    );
    run_git(&outer_dir, &["tag", "-d", "private-sub-tag"]);

    // (e5 - Review #175 I1) Ignored untracked file inside submodule MUST be refused without
    // `--force` (because `git worktree remove --force` deletes ignored untracked files too!) and
    // preserved intact!
    let ignored_file = outer_dir.join("local-secret.ignored");
    std::fs::write(&ignored_file, "keep-ignored\n").unwrap();
    let err_ign = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(e5) ignored untracked file inside submodule MUST be refused");
    let msg_ign = format!("{err_ign:#}");
    assert!(
        msg_ign.contains("third_party/outer") && msg_ign.contains("ignored"),
        "(e5) expected ignored file refusal, got: {msg_ign}"
    );
    assert_eq!(
        std::fs::read_to_string(&ignored_file).unwrap(),
        "keep-ignored\n",
        "(e5) ignored file must be preserved"
    );
    std::fs::remove_file(&ignored_file).unwrap();

    // (e6 - Review #175 I2) Direct symlink pointing to a managed worktree inside `tasks/` MUST be
    // rejected BEFORE canonicalization (both without and with `--force`), leaving real worktree intact!
    #[cfg(unix)]
    {
        let ext_link = tmp_canon.join("wt-external-symlink");
        std::os::unix::fs::symlink(&wt_path, &ext_link).unwrap();
        let tasks_link = ws.peer_tasks_dir("claude").join("symlink-alias");
        std::os::unix::fs::symlink(&wt_path, &tasks_link).unwrap();
        for link in [&ext_link, &tasks_link] {
            for use_force in [false, true] {
                let err_sym = state::remove_worktree(&ws, &conn, link.to_str().unwrap(), use_force)
                    .expect_err("(e6) symlink input pointing to managed worktree MUST be refused");
                let msg_sym = format!("{err_sym:#}");
                assert!(
                    msg_sym.contains("symlink"),
                    "(e6) expected symlink refusal for {}, got: {msg_sym}",
                    link.display()
                );
            }
        }
        assert!(wt_path.is_dir(), "(e6) real managed worktree must remain untouched");
        std::fs::remove_file(&ext_link).unwrap();
        std::fs::remove_file(&tasks_link).unwrap();
    }

    // (f) Modified AND untracked file inside NESTED submodule (`third_party/outer/inner`) -> REFUSED!
    std::fs::write(inner_dir.join("inner.txt"), "nested-dirty\n").unwrap();
    let err_f1 = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(f1) modified file inside nested submodule MUST be refused");
    let msg_f1 = format!("{err_f1:#}");
    assert!(
        msg_f1.contains("third_party/outer/inner") && msg_f1.contains("modified"),
        "(f1) expected nested submodule path + modified in error, got: {msg_f1}"
    );
    assert_eq!(
        std::fs::read_to_string(inner_dir.join("inner.txt")).unwrap(),
        "nested-dirty\n"
    );
    run_git(&inner_dir, &["checkout", "--", "inner.txt"]);

    let nested_untracked = inner_dir.join("nested-new.txt");
    std::fs::write(&nested_untracked, "nested-untracked\n").unwrap();
    let err_f2 = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(f2) untracked file inside nested submodule MUST be refused");
    let msg_f2 = format!("{err_f2:#}");
    assert!(
        msg_f2.contains("third_party/outer/inner") && msg_f2.contains("untracked"),
        "(f2) expected nested submodule path + untracked in error, got: {msg_f2}"
    );
    assert!(nested_untracked.is_file());
    std::fs::remove_file(&nested_untracked).unwrap();

    // (f3) Stash in the main worktree -> REFUSED!
    std::fs::write(wt_path.join("main-stash.txt"), "stash-in-main\n").unwrap();
    run_git(&wt_path, &["add", "main-stash.txt"]);
    run_git(&wt_path, &["stash", "push", "-m", "main-wt-stash"]);
    let err_ms = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(f3) stash in main worktree MUST be refused");
    assert!(
        format!("{err_ms:#}").contains("stash"),
        "(f3) expected stash refusal, got: {err_ms:#}"
    );
    run_git(&wt_path, &["stash", "drop"]);

    // (f4) Local-only detached HEAD commit in the main worktree -> REFUSED!
    let prev_branch = run_git(&wt_path, &["rev-parse", "--abbrev-ref", "HEAD"]);
    run_git(&wt_path, &["checkout", "--detach", "HEAD"]);
    std::fs::write(wt_path.join("detached.txt"), "orphan-commit\n").unwrap();
    run_git(&wt_path, &["add", "detached.txt"]);
    run_git(&wt_path, &["commit", "-m", "detached local-only commit"]);
    let err_det = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect_err("(f4) detached local-only commit in main worktree MUST be refused");
    assert!(
        format!("{err_det:#}").contains("local-only detached commit"),
        "(f4) expected detached local-only commit refusal, got: {err_det:#}"
    );
    run_git(&wt_path, &["checkout", &prev_branch]);

    // (g) Clean worktree with clean initialized submodule + nested submodule -> SUCCEEDS cleanly!
    let removed_clean = state::remove_worktree(&ws, &conn, "sub-guard", false)
        .expect("(g) clean worktree with clean initialized submodule + nested submodule must succeed");
    assert!(!Path::new(&removed_clean).exists());
    assert!(!wt_path.exists());

    // (h) `--force` removes dirty submodule + nested-submodule worktree cleanly as documented!
    let wt_force = make_wt("sub-force");
    std::fs::write(wt_force.join("third_party/outer/outer.txt"), "force-discard\n").unwrap();
    std::fs::write(wt_force.join("third_party/outer/inner/untracked.txt"), "force-discard\n").unwrap();
    let removed_force = state::remove_worktree(&ws, &conn, "sub-force", true)
        .expect("(h) `--force` must remove dirty nested-submodule worktree");
    assert!(!Path::new(&removed_force).exists());
    assert!(!wt_force.exists());

    // (i - Review #176 I3) Offline submodule (no `refs/remotes/*`) whose commit object exists ONLY
    // as an unreachable/unreferenced loose object in `<owner_repo>/.git/modules/third_party/outer`
    // MUST STILL BE REFUSED without `--force` (mere `cat-file -e` is NOT durable retention)!
    let wt_offline = make_wt("sub-offline");
    let off_outer = wt_offline.join("third_party/outer");
    let off_orig = run_git(&off_outer, &["rev-parse", "HEAD"]);
    run_git(&off_outer, &["remote", "remove", "origin"]);
    run_git(&off_outer, &["checkout", "-b", "offline-loose-branch"]);
    std::fs::write(off_outer.join("loose.txt"), "unreachable-in-owner\n").unwrap();
    run_git(&off_outer, &["add", "loose.txt"]);
    run_git(&off_outer, &["commit", "-m", "loose commit only"]);
    let loose_sha = run_git(&off_outer, &["rev-parse", "HEAD"]);
    run_git(&off_outer, &["checkout", "--detach", &off_orig]);

    // Copy the commit object into owner's `.git/modules/third_party/outer` WITHOUT creating any
    // durable branch/remote/tag ref (FETCH_HEAD only -> unreachable/GC-able loose object!).
    let owner_mod = root.join(".git/modules/third_party/outer");
    run_git(
        &root,
        &[
            "--git-dir",
            owner_mod.to_str().unwrap(),
            "-c",
            "protocol.file.allow=always",
            "fetch",
            "--no-tags",
            off_outer.to_str().unwrap(),
            "offline-loose-branch",
        ],
    );
    // Confirm the object physically exists in `owner_mod` (would fool `cat-file -e`!), yet removal MUST refuse!
    run_git(
        &root,
        &[
            "--git-dir",
            owner_mod.to_str().unwrap(),
            "cat-file",
            "-e",
            &format!("{loose_sha}^{{commit}}"),
        ],
    );
    let err_off = state::remove_worktree(&ws, &conn, "sub-offline", false)
        .expect_err("(i) offline unreachable loose object in owner module store MUST still be refused");
    let msg_off = format!("{err_off:#}");
    assert!(
        msg_off.contains("not durably reachable") && msg_off.contains(&loose_sha),
        "(i) expected durable-reachability refusal naming {loose_sha}, got: {msg_off}"
    );
    state::remove_worktree(&ws, &conn, "sub-offline", true).unwrap();
}

#[test]
#[ignore = "invoked in isolated subprocess by test_item72_integration_pre_main_strips_peerswarm_env_and_protects_decoy_dir"]
fn test_item72_integration_child_discover_and_db_ignore_poisoned_env() {
    for key in [
        "PEERSWARM_ROOT",
        "PEERSWARM_STATE_DIR",
        "PEERSWARM_CACHES",
        "PEERSWARM_PEER",
        "PEERSWARM_HOST_ROLE",
        "PEERSWARM_JOB_ID",
        "PEERSWARM_LOCKS_HELD",
        "PEERSWARM_TMUX_SOCKET",
    ] {
        assert!(
            std::env::var_os(key).is_none(),
            "inherited {key} must be stripped before integration test main()"
        );
    }
    let (tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    assert!(ws.state_dir.starts_with(tmp.path()));
    assert!(ws.db_path.starts_with(tmp.path()));
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    assert!(peerswarm::db::get_meta(&conn, "version").is_some());
}

#[test]
fn test_item72_integration_pre_main_strips_peerswarm_env_and_protects_decoy_dir() {
    if std::env::var_os("PS_ITEM72_DECOY_SUBPROC").is_some() {
        return;
    }
    let decoy = TempDir::new().unwrap();
    let decoy_path = decoy.path().canonicalize().unwrap();
    let mtime_before = std::fs::metadata(&decoy_path).unwrap().modified().unwrap();
    let exe = std::env::current_exe().unwrap();

    // Re-exec THIS integration test binary with poisoned `PEERSWARM_*` env vars pointing at
    // `<decoy>` and run the isolated `#[ignore]` child test via `--ignored --exact`; prove `<decoy>`
    // stays 100% untouched and the child actually ran (`1 passed; 0 failed`)!
    let out = Command::new(&exe)
        .env("PS_ITEM72_DECOY_SUBPROC", "1")
        .env("PEERSWARM_ROOT", &decoy_path)
        .env("PEERSWARM_STATE_DIR", decoy_path.join("state"))
        .env("PEERSWARM_CACHES", decoy_path.join("caches"))
        .env("PEERSWARM_PEER", "decoy-peer")
        .env("PEERSWARM_HOST_ROLE", "worker")
        .env("PEERSWARM_JOB_ID", "999999")
        .env("PEERSWARM_LOCKS_HELD", "gpu0")
        .env("PEERSWARM_TMUX_SOCKET", decoy_path.join("tmux.sock"))
        .args([
            "--ignored",
            "--exact",
            "test_item72_integration_child_discover_and_db_ignore_poisoned_env",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "integration decoy subprocess failed:\nstdout={stdout}\nstderr={stderr}"
    );
    assert!(
        stdout.contains("1 passed; 0 failed"),
        "expected exact child test execution ('1 passed; 0 failed'), got:\nstdout={stdout}\nstderr={stderr}"
    );

    let entries: Vec<_> = std::fs::read_dir(&decoy_path)
        .unwrap()
        .collect::<std::io::Result<Vec<_>>>()
        .unwrap();
    assert!(
        entries.is_empty(),
        "Item #72: integration decoy directory was mutated! entries={entries:?}"
    );
    assert_eq!(
        std::fs::metadata(&decoy_path).unwrap().modified().unwrap(),
        mtime_before,
        "Item #72: integration decoy directory mtime changed!"
    );
}

#[test]
fn test_colab_item51_isolated_ssh_key_agent_strip_pre_new_fail_closed_and_teardown() {
    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock_colab_item51");
    let mock_bin_dir = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin_dir).unwrap();
    let calls_log = mock_dir.join("colab_calls.jsonl");
    let ssh_calls_log = mock_dir.join("ssh_calls.jsonl");
    let state_file = mock_dir.join("sessions_state.json");
    std::fs::write(&state_file, "{}").unwrap();
    let mock_bin = mock_dir.join("fake-colab");
    let mock_ssh = mock_bin_dir.join("ssh");

    // Self-contained recording fake `colab` CLI (`usage`, `new`, `sessions`, `stop`).
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

CALLS = Path({calls_log:?})
STATE = Path({state_file:?})
argv = sys.argv[1:]
cfg = None
i = 0
while i < len(argv) and argv[i].startswith("--"):
    if argv[i] == "--config" and i + 1 < len(argv):
        cfg = Path(argv[i + 1])
        i += 2
    else:
        i += 1
sub = argv[i] if i < len(argv) else ""
rest = argv[i + 1:]

with CALLS.open("a") as f:
    f.write(json.dumps({{
        "sub": sub,
        "argv": argv,
        "ssh_auth_sock": os.environ.get("SSH_AUTH_SOCK"),
        "ssh_agent_pid": os.environ.get("SSH_AGENT_PID"),
    }}) + "\n")

def load_state():
    return json.loads(STATE.read_text()) if STATE.exists() else {{}}

def save_state(d):
    STATE.write_text(json.dumps(d))

if sub == "usage":
    print("Current balance: 50.00\nUsage rate: 1.00/hr\nActive assignments: 0")
    sys.exit(0)
elif sub == "new":
    sess = rest[rest.index("-s") + 1]
    ep = f"m-s-ep-{{sess}}"
    st = load_state()
    st[sess] = ep
    save_state(st)
    if cfg is not None:
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.write_text(json.dumps({{sess: {{"name": sess, "endpoint": ep}}}}))
    print(f"[colab] Creating session '{{sess}}'...\n[colab] Session READY.")
    sys.exit(0)
elif sub == "sessions":
    st = load_state()
    if not st:
        print("[colab] No active sessions found on server.")
    else:
        for name, ep in st.items():
            print(f"[{{name}}] {{ep}} | Hardware: T4 | Shape: STANDARD | Variant: GPU")
    sys.exit(0)
elif sub == "stop":
    sess = rest[rest.index("-s") + 1]
    st = load_state()
    st.pop(sess, None)
    save_state(st)
    print(f"Stopped {{sess}}")
    sys.exit(0)
sys.exit(1)
"#,
        calls_log = calls_log.display().to_string(),
        state_file = state_file.display().to_string(),
    );
    std::fs::write(&mock_bin, script).unwrap();

    // Recording fake OpenSSH `ssh` capturing full argv + agent env vars.
    let ssh_script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

SSH_CALLS = Path({ssh_calls_log:?})
argv = sys.argv[1:]
with SSH_CALLS.open("a") as f:
    f.write(json.dumps({{
        "argv": argv,
        "ssh_auth_sock": os.environ.get("SSH_AUTH_SOCK"),
        "ssh_agent_pid": os.environ.get("SSH_AGENT_PID"),
    }}) + "\n")
if argv and "FAIL42" in argv[-1]:
    sys.exit(42)
print("SSH_OK")
sys.exit(0)
"#,
        ssh_calls_log = ssh_calls_log.display().to_string(),
    );
    std::fs::write(&mock_ssh, ssh_script).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&mock_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&mock_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    enable_colab_in_repo(&root, &mock_bin, 2, 1, 120);
    let mock_path = colab_mock_path_env(&mock_dir);
    let bin = bin_path();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let expected_key = ws.state_dir.join("secrets/colab/ssh_ed25519");
    let expected_pub = ws.state_dir.join("secrets/colab/ssh_ed25519.pub");

    let insert_job = |name: &str| -> (i64, String) {
        let sess = format!("ps-j-{name}");
        let cfg = ws.work_dir.join(format!("colab/{name}/sessions.json"));
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at, exec_mode)
             VALUES (?1, ?2, 'colab', 'agy', '.', '[]', 'true', 'data/c.log', 'data/c.exit', 'running', '2026-11-30T00:00:00Z', '2026-11-30T00:00:00Z', 'colab')",
            rusqlite::params![name, format!("peerswarm-demo-{name}.service")],
        )
        .unwrap();
        let jid = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO colab_jobs (job_id, session_name, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at)
             VALUES (?1, ?2, ?3, 'T4', 0, 10.0, 60, 'queued', '2026-11-30T00:00:00Z')",
            rusqlite::params![jid, sess, cfg.display().to_string()],
        )
        .unwrap();
        (jid, sess)
    };

    let run_supervise = |jid: i64, cmd_arg: &str| -> std::process::Output {
        Command::new(&bin)
            .env("PATH", &mock_path)
            .env("SSH_AUTH_SOCK", "/tmp/fake-host-agent.sock")
            .env("SSH_AGENT_PID", "54321")
            .args([
                "--root",
                root.to_str().unwrap(),
                "colab",
                "_supervise",
                "--job-id",
                &jid.to_string(),
                "--provision-timeout",
                "15",
                "--",
                cmd_arg,
            ])
            .output()
            .unwrap()
    };

    let read_jsonl = |path: &Path| -> Vec<serde_json::Value> {
        if !path.exists() {
            return Vec::new();
        }
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };

    let fetch_colab = |jid: i64| -> (String, Option<String>, bool) {
        conn.query_row(
            "SELECT state, stop_reason, teardown_verified FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![jid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0)),
        )
        .unwrap()
    };

    // Pre-`colab new` fail-closed security matrix (Review #203 [IMPORTANT]):
    // Every structural OR cryptographic violation MUST abort with ZERO `colab new` calls and
    // ZERO key/passphrase bytes in stderr!
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let sec_dir = ws.state_dir.join("secrets");
        let colab_sec = sec_dir.join("colab");
        std::fs::create_dir_all(&colab_sec).unwrap();
        std::fs::set_permissions(&sec_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&colab_sec, std::fs::Permissions::from_mode(0o700)).unwrap();

        let assert_pre_new_fail = |name: &str, forbidden_leak: &str| {
            let _ = std::fs::remove_file(&calls_log);
            let (jid, _) = insert_job(name);
            let out = run_supervise(jid, "OK");
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{name} must fail closed; stderr={stderr}");
            assert!(
                read_jsonl(&calls_log).iter().all(|c| c["sub"] != "new"),
                "{name} must fail BEFORE `colab new`: {:?}",
                read_jsonl(&calls_log)
            );
            assert!(
                !stderr.contains("BEGIN OPENSSH PRIVATE KEY") && !stderr.contains(forbidden_leak),
                "{name} stderr must never leak key/passphrase material: {stderr}"
            );
            let (st, reason, verified) = fetch_colab(jid);
            assert_eq!(st, "failed");
            assert_eq!(reason.as_deref(), Some("ssh_identity_failed"));
            assert!(verified);
        };

        // (a) Unsafe 0644 private key
        std::fs::write(&expected_key, "DUMMY_UNSAFE_KEY_LEAK").unwrap();
        std::fs::write(&expected_pub, "ssh-ed25519 AAAA peerswarm-colab\n").unwrap();
        std::fs::set_permissions(&expected_key, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&expected_pub, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_pre_new_fail("bad-mode", "DUMMY_UNSAFE_KEY_LEAK");

        // (b) Symlinked private key
        let outside_key = root.join("outside-priv-key");
        std::fs::write(&outside_key, "OUTSIDE_KEY_LEAK").unwrap();
        std::fs::set_permissions(&outside_key, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::remove_file(&expected_key).unwrap();
        std::os::unix::fs::symlink(&outside_key, &expected_key).unwrap();
        assert_pre_new_fail("sym-key", "OUTSIDE_KEY_LEAK");
        std::fs::remove_file(&expected_key).unwrap();

        // (c) Corrupted private key (valid 0600 permissions, invalid key contents)
        std::fs::write(&expected_key, "CORRUPTED_KEY_SENTINEL_XYZ\n").unwrap();
        std::fs::set_permissions(&expected_key, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_pre_new_fail("corrupt-key", "CORRUPTED_KEY_SENTINEL_XYZ");

        // (d) Passphrase-encrypted Ed25519 key
        let enc_key = root.join("enc_ed25519");
        assert!(Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "passphrase-leak-sentinel", "-f"])
            .arg(&enc_key)
            .status()
            .unwrap()
            .success());
        std::fs::write(&expected_key, std::fs::read(&enc_key).unwrap()).unwrap();
        std::fs::write(&expected_pub, std::fs::read(enc_key.with_extension("pub")).unwrap()).unwrap();
        std::fs::set_permissions(&expected_key, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(&expected_pub, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_pre_new_fail("encrypted-key", "passphrase-leak-sentinel");

        // (e) RSA key (wrong key type)
        let rsa_key = root.join("wrong_rsa");
        assert!(Command::new("ssh-keygen")
            .args(["-q", "-t", "rsa", "-b", "2048", "-N", "", "-f"])
            .arg(&rsa_key)
            .status()
            .unwrap()
            .success());
        std::fs::write(&expected_key, std::fs::read(&rsa_key).unwrap()).unwrap();
        std::fs::write(&expected_pub, std::fs::read(rsa_key.with_extension("pub")).unwrap()).unwrap();
        std::fs::set_permissions(&expected_key, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(&expected_pub, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_pre_new_fail("rsa-key", "ssh-rsa ");

        // (f) Mismatched `.pub` (two different valid Ed25519 keypairs)
        let ed_a = root.join("ed_a");
        let ed_b = root.join("ed_b");
        for p in [&ed_a, &ed_b] {
            assert!(Command::new("ssh-keygen")
                .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                .arg(p)
                .status()
                .unwrap()
                .success());
        }
        let pub_b_bytes = std::fs::read(ed_b.with_extension("pub")).unwrap();
        let pub_b_str = String::from_utf8_lossy(&pub_b_bytes);
        let pub_b_blob = pub_b_str.split_whitespace().nth(1).unwrap().to_string();
        std::fs::write(&expected_key, std::fs::read(&ed_a).unwrap()).unwrap();
        std::fs::write(&expected_pub, &pub_b_bytes).unwrap();
        std::fs::set_permissions(&expected_key, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(&expected_pub, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_pre_new_fail("mismatched-pub", &pub_b_blob);

        // (f2) Multi-line `.pub` (valid matching first line + second line) -> fail-closed BEFORE `colab new`
        let pub_a_str = String::from_utf8(std::fs::read(ed_a.with_extension("pub")).unwrap()).unwrap();
        let pub_a_line = pub_a_str.trim_end_matches('\n');
        let pub_a_blob = pub_a_line.split_whitespace().nth(1).unwrap().to_string();
        std::fs::write(&expected_key, std::fs::read(&ed_a).unwrap()).unwrap();
        std::fs::write(
            &expected_pub,
            format!("{pub_a_line}\nssh-ed25519 AAAA_SECOND_LINE_INJECTED extra\n"),
        )
        .unwrap();
        std::fs::set_permissions(&expected_key, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::set_permissions(&expected_pub, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_pre_new_fail("multiline-pub", "AAAA_SECOND_LINE_INJECTED");

        // (f3) Control-character `.pub` (CRLF / embedded CR / NUL / ESC) -> fail-closed BEFORE `colab new`
        for (case_name, bad_pub) in [
            ("crlf-pub", format!("{pub_a_line}\r\n")),
            ("ctrl-pub", format!("{pub_a_line}\x1bCTL_INJECT_SENTINEL\n")),
        ] {
            std::fs::write(&expected_pub, bad_pub.as_bytes()).unwrap();
            std::fs::set_permissions(&expected_pub, std::fs::Permissions::from_mode(0o600)).unwrap();
            assert_pre_new_fail(case_name, &pub_a_blob);
        }

        // Clean bad fixtures so clean run auto-generates a genuine Ed25519 keypair!
        std::fs::remove_file(&expected_key).unwrap();
        std::fs::remove_file(&expected_pub).unwrap();
    }

    // (g) Clean run auto-generates `secrets/colab/ssh_ed25519`, invokes direct `ssh` with full
    //     hermetic isolation options + `colab --config ... ssh --proxy-mode -s <sess> -i <key>`,
    //     strips `SSH_AUTH_SOCK`/`SSH_AGENT_PID`, and completes verified `colab stop` teardown!
    let _ = std::fs::remove_file(&calls_log);
    let _ = std::fs::remove_file(&ssh_calls_log);
    let (jid_ok, sess_ok) = insert_job("clean-ok");
    let out_ok = run_supervise(jid_ok, "OK");
    assert!(
        out_ok.status.success(),
        "clean colab supervise failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_ok.stdout),
        String::from_utf8_lossy(&out_ok.stderr)
    );
    let ssh_calls = read_jsonl(&ssh_calls_log);
    assert_eq!(ssh_calls.len(), 1, "expected exactly 1 direct `ssh` call: {ssh_calls:?}");
    let ssh_call = &ssh_calls[0];
    let argv: Vec<String> = ssh_call["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(argv.windows(2).any(|w| w == ["-F", "/dev/null"]), "missing -F /dev/null: {argv:?}");
    for req in [
        "IdentitiesOnly=yes",
        "IdentityAgent=none",
        "ForwardAgent=no",
        "ForwardX11=no",
        "ClearAllForwardings=yes",
        "BatchMode=yes",
        "StrictHostKeyChecking=no",
        "UserKnownHostsFile=/dev/null",
        "GlobalKnownHostsFile=/dev/null",
    ] {
        assert!(
            argv.windows(2).any(|w| w == ["-o", req]),
            "missing required OpenSSH isolation option `-o {req}`: {argv:?}"
        );
    }
    assert!(
        argv.windows(2).any(|w| w == ["-i", expected_key.to_str().unwrap()]),
        "missing dedicated `-i` key: {argv:?}"
    );
    let proxy_opt = argv
        .iter()
        .find(|a| a.starts_with("ProxyCommand="))
        .expect("expected ProxyCommand option");
    assert!(proxy_opt.contains("--proxy-mode"), "ProxyCommand must use --proxy-mode: {proxy_opt}");
    assert!(proxy_opt.contains(&sess_ok), "ProxyCommand must include session name: {proxy_opt}");
    assert!(
        proxy_opt.contains(expected_key.to_str().unwrap()),
        "ProxyCommand must pass isolated key path: {proxy_opt}"
    );
    assert!(
        ssh_call["ssh_auth_sock"].is_null(),
        "SSH_AUTH_SOCK MUST be stripped on `ssh`: {ssh_call:?}"
    );
    assert!(
        ssh_call["ssh_agent_pid"].is_null(),
        "SSH_AGENT_PID MUST be stripped on `ssh`: {ssh_call:?}"
    );
    assert!(read_jsonl(&calls_log).iter().any(|c| c["sub"] == "stop"));
    let (st_ok, reason_ok, verified_ok) = fetch_colab(jid_ok);
    assert_eq!(st_ok, "stopped");
    assert_eq!(reason_ok.as_deref(), Some("completed"));
    assert!(verified_ok);
    assert!(
        !String::from_utf8_lossy(&out_ok.stderr).contains("BEGIN OPENSSH PRIVATE KEY"),
        "logs must never contain private key material"
    );

    // (h) Non-zero remote `ssh` exit (`42`) STILL runs `colab stop` + verified teardown AND preserves exit code `42`!
    let _ = std::fs::remove_file(&calls_log);
    let _ = std::fs::remove_file(&ssh_calls_log);
    let (jid_fail, _) = insert_job("ssh-fail42");
    let out_fail = run_supervise(jid_fail, "FAIL42");
    assert_eq!(
        out_fail.status.code(),
        Some(42),
        "non-zero remote `ssh` exit code 42 must be preserved: stderr={}",
        String::from_utf8_lossy(&out_fail.stderr)
    );
    let calls_fail = read_jsonl(&calls_log);
    assert!(
        calls_fail.iter().any(|c| c["sub"] == "stop"),
        "non-zero remote `ssh` exit MUST still run `colab stop`: {calls_fail:?}"
    );
    let (st_fail, reason_fail, verified_fail) = fetch_colab(jid_fail);
    assert_eq!(st_fail, "failed");
    assert_eq!(reason_fail.as_deref(), Some("exit_42"));
    assert!(verified_fail, "non-zero remote `ssh` exit MUST still complete verified teardown");
}

#[test]
fn test_item85_remote_host_build_locks_isolation_cargo_jobs_psi_and_release() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    // Configure realistic raptor + maxq + maxq-build + kakapo resources with host_aliases
    std::fs::write(
        root.join("peerswarm.toml"),
        r#"[project]
name = "item85-demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[telemetry]
host_aliases = { local = "raptor", oliver = "maxq" }

[github]
enabled = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
yolo = true

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
yolo = true

[resources]
order = ["sparks", "gpu0", "gpu1", "kakapo", "maxq", "maxq-build", "build", "cpu-gate"]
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

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.maxq-build]
capacity = 2
ssh_host = "maxq"
default_build_jobs = 8
pressure_check = true
max_cpu_psi_avg10 = 10.0
max_mem_psi_avg10 = 5.0

[resources.definitions.build]
capacity = 2

[resources.definitions.cpu-gate]
capacity = 1
"#,
    )
    .unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    // Scratch HOME + fake `systemctl`/`systemd-run` so tests can NEVER touch real user systemd units.
    let scratch_home = root.join("scratch-home");
    std::fs::create_dir_all(&scratch_home).unwrap();
    let mock_dir = root.join("mock-ssh-item85");
    let mock_bin = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();
    std::fs::write(
        mock_bin.join("systemctl"),
        "#!/usr/bin/env bash\necho offline\nexit 1\n",
    )
    .unwrap();
    std::fs::write(
        mock_bin.join("systemd-run"),
        "#!/usr/bin/env bash\necho 'mock systemd-run unavailable' >&2\nexit 1\n",
    )
    .unwrap();
    let ssh_path = mock_bin.join("ssh");
    let mock_script = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
MOCK_DIR={mock_dir}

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

if [[ "$REMOTE_CMD" == *"PEERSWARM_WORKER_COMPAT_PROBE"* ]]; then
    printf 'COMPAT host=%s\n' "$HOST" >> "$MOCK_DIR/compat_calls.log"
    if [ -f "$MOCK_DIR/partitioned" ] || [ -f "$MOCK_DIR/partitioned_$HOST" ]; then
        echo "ssh: connect to host $HOST: Connection timed out" >&2
        exit 255
    fi
    if [ -f "$MOCK_DIR/worker_compat_fail" ]; then
        echo "error: unrecognized subcommand 'worker-compat'" >&2
        exit 2
    fi
    if [ -f "$MOCK_DIR/worker_compat_json" ]; then
        cat "$MOCK_DIR/worker_compat_json"
        exit 0
    fi
    echo '{{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"mock-compat"}}'
    exit 0
fi

printf 'CALL host=%s cmd=%s\n' "$HOST" "$REMOTE_CMD" >> "$MOCK_DIR/ssh_calls.log"

if [[ "$REMOTE_CMD" == *"PEERSWARM_PSI_PROBE"* ]]; then
    CPU_VAL="0.00"
    MEM_VAL="0.00"
    [ -f "$MOCK_DIR/psi_cpu" ] && CPU_VAL="$(cat "$MOCK_DIR/psi_cpu")"
    [ -f "$MOCK_DIR/psi_mem" ] && MEM_VAL="$(cat "$MOCK_DIR/psi_mem")"
    printf 'CPU:some avg10=%s avg60=0.00 avg300=0.00 total=1\n' "$CPU_VAL"
    printf 'MEM:some avg10=%s avg60=0.00 avg300=0.00 total=1\n' "$MEM_VAL"
    exit 0
fi

if [ -f "$MOCK_DIR/disconnect_next" ]; then
    echo "ssh: connect to host $HOST: Connection refused" >&2
    exit 255
fi

if [[ "$REMOTE_CMD" == *"PEERSWARM_LAYOUT_PROBE"* ]]; then
    echo "REMOTE_UNITS_DIR=/tmp"
    exit 0
fi

if [[ "$REMOTE_CMD" == *"systemctl --user show "* ]]; then
    STATE="inactive"
    [ -f "$MOCK_DIR/remote_state" ] && STATE="$(cat "$MOCK_DIR/remote_state")"
    if [ "$STATE" = "active" ]; then
        printf 'LoadState=loaded\nActiveState=active\nSubState=running\n'
    else
        printf 'LoadState=not-found\nActiveState=inactive\nSubState=dead\n'
    fi
    exit 0
fi

if [[ "$REMOTE_CMD" == *"systemctl --user stop "* ]]; then
    printf 'inactive\n' > "$MOCK_DIR/remote_state"
    exit 0
fi

if [[ "$REMOTE_CMD" == *"FENCED_QUIESCENT"* ]]; then
    echo "FENCED_QUIESCENT"
    exit 0
fi

if [[ "$REMOTE_CMD" == *"systemd-run --user "* ]]; then
    printf '%s\n' "$REMOTE_CMD" >> "$MOCK_DIR/launches.log"
    if [ -f "$MOCK_DIR/drop_mid_run" ]; then
        printf 'active\n' > "$MOCK_DIR/remote_state"
        touch "$MOCK_DIR/remote_started"
        echo "ssh: client_loop: send disconnect: Broken pipe" >&2
        exit 255
    fi
    if [ -f "$MOCK_DIR/hold_remote" ]; then
        touch "$MOCK_DIR/remote_started"
        i=0
        while [ -f "$MOCK_DIR/hold_remote" ] && [ "$i" -lt 150 ]; do
            sleep 0.1
            i=$((i + 1))
        done
    fi
    EC="0"
    [ -f "$MOCK_DIR/exit_code" ] && EC="$(cat "$MOCK_DIR/exit_code")"
    exit "$EC"
fi

exit 0
"#,
        mock_dir = serde_json::to_string(mock_dir.to_str().unwrap()).unwrap(),
    );
    std::fs::write(&ssh_path, mock_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for f in ["ssh", "systemctl", "systemd-run"] {
            std::fs::set_permissions(mock_bin.join(f), std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
    }
    let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let mock_path = format!("{}:{sys_path}", mock_bin.display());

    // 1. Reject coordinator-local locks (`build`, `cpu-gate`, `gpu0`, `gpu1`, `sparks`) and wrong
    //    remote host (`kakapo`) on `--host maxq` with clear actionable error (N3), 0 DB rows, 0 SSH calls.
    for (bad_locks, expected_owner, is_compile) in [
        ("build", "raptor", true),
        ("cpu-gate", "raptor", true),
        ("gpu0", "raptor", false),
        ("gpu1", "raptor", false),
        ("sparks", "raptor", false),
        ("kakapo", "kakapo", false),
        ("build,maxq-build", "raptor", true),
    ] {
        let out = Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "job",
                "run",
                "--name",
                "bad-host-lock",
                "--peer",
                "codex",
                "--host",
                "maxq",
                "--locks",
                bad_locks,
                "--",
                "true",
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "--host maxq --locks {bad_locks} MUST fail closed"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_owner),
            "--host maxq --locks {bad_locks} stderr missing owner '{expected_owner}': {stderr}"
        );
        assert!(
            stderr.contains("maxq-build"),
            "--host maxq --locks {bad_locks} stderr missing maxq-build: {stderr}"
        );
        assert!(
            stderr.contains("omitting --locks provides no concurrency protection"),
            "--host maxq --locks {bad_locks} stderr missing N3 warning: {stderr}"
        );
        if is_compile {
            assert!(
                stderr.contains("do not use exclusive/GPU locks for compiles"),
                "--host maxq --locks {bad_locks} must warn against GPU locks for compiles: {stderr}"
            );
        }
    }
    // N6: `--lane colab` with `--locks` is explicitly refused (0 DB rows)
    let out_colab_lock = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "colab-bad-lock",
            "--lane",
            "colab",
            "--locks",
            "build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!out_colab_lock.status.success());
    assert!(
        String::from_utf8_lossy(&out_colab_lock.stderr)
            .contains("Colab") || String::from_utf8_lossy(&out_colab_lock.stderr).contains("--lane colab"),
        "unexpected colab refusal stderr: {}",
        String::from_utf8_lossy(&out_colab_lock.stderr)
    );
    assert!(
        jobs::list_jobs_raw(&conn, true, None, None).unwrap().is_empty(),
        "rejected remote/colab lock attempts must not insert any job rows"
    );
    assert!(
        !mock_dir.join("ssh_calls.log").exists(),
        "rejected remote lock attempts must make ZERO ssh calls"
    );

    let wait_job_terminal = |conn: &rusqlite::Connection, jid: i64| -> String {
        let dl = Instant::now() + Duration::from_secs(15);
        loop {
            let rec = jobs::get_job(conn, jid).unwrap();
            if matches!(rec.status.as_str(), "succeeded" | "failed" | "stopped") {
                return rec.status;
            }
            assert!(
                Instant::now() < dl,
                "timed out waiting for job #{jid} to finish (status={})",
                rec.status
            );
            thread::sleep(Duration::from_millis(80));
        }
    };

    // 2. `--host maxq --locks maxq-build` succeeds and enforces CARGO_BUILD_JOBS <= 8:
    //    (a) unset -> 8, (b) caller=4 -> 4, (c) caller=24 -> clamped to 8.
    for (case_name, env_val, expected_cap) in [
        ("cap-default", None, "CARGO_BUILD_JOBS=8"),
        ("cap-lower", Some("4"), "CARGO_BUILD_JOBS=4"),
        ("cap-clamped", Some("24"), "CARGO_BUILD_JOBS=8"),
    ] {
        let _ = std::fs::remove_file(mock_dir.join("launches.log"));
        let mut cmd = Command::new(&bin);
        cmd.env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .env_remove("CARGO_BUILD_JOBS")
            .args([
                "--root",
                root.to_str().unwrap(),
                "--json",
                "job",
                "run",
                "--name",
                case_name,
                "--peer",
                "codex",
                "--host",
                "maxq",
                "--locks",
                "maxq-build",
                "--",
                "cargo",
                "test",
            ]);
        if let Some(v) = env_val {
            cmd.env("CARGO_BUILD_JOBS", v);
        }
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "case {case_name} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let rec: peerswarm::models::JobRecord = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(wait_job_terminal(&conn, rec.id), "succeeded", "case {case_name}");
        let launches = std::fs::read_to_string(mock_dir.join("launches.log")).unwrap();
        assert!(
            launches.contains(&format!("--setenv={expected_cap}")),
            "case {case_name} expected --setenv={expected_cap} in remote command, got:\n{launches}"
        );
        assert_eq!(
            query_resource_entry(&ws, &mut conn, "maxq-build").held_slots,
            0,
            "lease must be released after {case_name}"
        );
    }

    // 3. Lease release on remote failure (exit 7), pre-launch SSH failure, AND mid-run SSH drop
    //    (Review #216 N5: mid-run SSH drop keeps the lease fenced until remote unit is confirmed finished!).
    std::fs::write(mock_dir.join("exit_code"), "7").unwrap();
    let out_fail = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxq-fail-exit7",
            "--peer",
            "codex",
            "--host",
            "maxq",
            "--locks",
            "maxq-build",
            "--",
            "false",
        ])
        .output()
        .unwrap();
    assert!(out_fail.status.success());
    let rec_fail: peerswarm::models::JobRecord = serde_json::from_slice(&out_fail.stdout).unwrap();
    assert_eq!(wait_job_terminal(&conn, rec_fail.id), "failed");
    std::fs::remove_file(mock_dir.join("exit_code")).unwrap();
    let dl_rel = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq-build").held_slots != 0 {
        assert!(Instant::now() < dl_rel, "maxq-build lease not released after remote failure");
        thread::sleep(Duration::from_millis(50));
    }

    // (3b) Pre-launch SSH failure (layout probe exit 255): zero remote unit started -> releases immediately
    std::fs::write(mock_dir.join("disconnect_next"), "1").unwrap();
    let out_pre = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxq-prelaunch-ssh-err",
            "--peer",
            "codex",
            "--host",
            "maxq",
            "--locks",
            "maxq-build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(out_pre.status.success());
    let rec_pre: peerswarm::models::JobRecord = serde_json::from_slice(&out_pre.stdout).unwrap();
    assert_eq!(wait_job_terminal(&conn, rec_pre.id), "failed");
    std::fs::remove_file(mock_dir.join("disconnect_next")).unwrap();
    let dl_pre = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq-build").held_slots != 0 {
        assert!(Instant::now() < dl_pre, "maxq-build lease not released after pre-launch ssh error");
        thread::sleep(Duration::from_millis(50));
    }

    // (3c) Mid-run SSH disconnect (exit 255 after remote unit started): lease MUST remain fenced
    //      while remote unit is still `active`, and release ONLY after confirmed `inactive`!
    let _ = std::fs::remove_file(mock_dir.join("remote_started"));
    std::fs::write(mock_dir.join("drop_mid_run"), "1").unwrap();
    let out_mid = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxq-midrun-ssh-drop",
            "--peer",
            "codex",
            "--host",
            "maxq",
            "--locks",
            "maxq-build",
            "--",
            "sleep",
            "5",
        ])
        .output()
        .unwrap();
    assert!(out_mid.status.success());
    let rec_mid: peerswarm::models::JobRecord = serde_json::from_slice(&out_mid.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_started"), 10);
    // Give local supervisor a moment to observe SSH exit 255 and enter reconciling
    thread::sleep(Duration::from_millis(500));
    let _ = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "list"])
        .output()
        .unwrap();
    assert_eq!(
        query_resource_entry(&ws, &mut conn, "maxq-build").held_slots,
        1,
        "N5: mid-run SSH drop MUST keep lease fenced while remote unit is still active"
    );
    // Now mark remote unit confirmed finished (`inactive`) and trigger reconciliation via `job wait`
    std::fs::remove_file(mock_dir.join("drop_mid_run")).unwrap();
    std::fs::write(mock_dir.join("remote_state"), "inactive\n").unwrap();
    let _ = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &rec_mid.id.to_string(),
            "--timeout",
            "10",
        ])
        .output()
        .unwrap();
    let dl_mid = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq-build").held_slots != 0 {
        assert!(
            Instant::now() < dl_mid,
            "N5: maxq-build lease must release once remote unit is confirmed finished"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // 4. Remote PSI pressure check delays NEW grants without stopping already-running jobs,
    //    and `peerswarm resource status` displays host tags `[raptor]` / `[maxq]` + `@host`.
    let _ = std::fs::remove_file(mock_dir.join("remote_started"));
    std::fs::write(mock_dir.join("hold_remote"), "1").unwrap();
    std::fs::write(mock_dir.join("psi_cpu"), "1.00").unwrap();
    let out_j1 = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxq-psi-running",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--locks",
            "maxq-build",
            "--",
            "sleep",
            "1",
        ])
        .output()
        .unwrap();
    assert!(out_j1.status.success());
    let rec_j1: peerswarm::models::JobRecord = serde_json::from_slice(&out_j1.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_started"), 10);
    assert_eq!(query_resource_entry(&ws, &mut conn, "maxq-build").held_slots, 1);

    // Raise remote PSI above threshold (25.00 > 10.0) before launching job 2
    std::fs::write(mock_dir.join("psi_cpu"), "25.00").unwrap();
    let out_j2 = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxq-psi-delayed",
            "--peer",
            "codex",
            "--host",
            "maxq",
            "--locks",
            "maxq-build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(out_j2.status.success());
    let rec_j2: peerswarm::models::JobRecord = serde_json::from_slice(&out_j2.stdout).unwrap();

    // Wait for job 2 ticket to enqueue, then verify it stays delayed (held_slots stays 1, NOT 2)
    let dl_q = Instant::now() + Duration::from_secs(10);
    loop {
        let entry = query_resource_entry(&ws, &mut conn, "maxq-build");
        if entry.queued.iter().any(|q| q.owner == "codex") {
            break;
        }
        assert!(Instant::now() < dl_q, "expected job 2 to queue under high remote PSI");
        thread::sleep(Duration::from_millis(50));
    }
    thread::sleep(Duration::from_millis(700));
    let entry_under_psi = query_resource_entry(&ws, &mut conn, "maxq-build");
    assert_eq!(
        entry_under_psi.held_slots, 1,
        "high remote PSI must delay NEW grant while keeping running job 1 alive"
    );
    assert_eq!(entry_under_psi.host, "maxq");
    assert!(entry_under_psi.pressure_check);
    assert_eq!(entry_under_psi.default_build_jobs, Some(8));
    assert_eq!(entry_under_psi.holders[0].job_host.as_deref(), Some("maxq"));
    assert_eq!(entry_under_psi.queued[0].job_host.as_deref(), Some("maxq"));

    // Verify human `peerswarm resource status` shows `[raptor]`, `[maxq]`, and `@maxq` on holder/waiter
    let status_out = Command::new(&bin)
        .env("HOME", &scratch_home)
        .args(["--root", root.to_str().unwrap(), "resource", "status"])
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_txt = String::from_utf8_lossy(&status_out.stdout);
    assert!(status_txt.contains("[raptor]"), "status missing [raptor]:\n{status_txt}");
    assert!(status_txt.contains("[maxq]"), "status missing [maxq]:\n{status_txt}");
    assert!(
        status_txt.contains("agy@maxq") && status_txt.contains("codex@maxq"),
        "status missing holder/waiter @maxq tags:\n{status_txt}"
    );

    // Drop remote PSI below threshold -> job 2 immediately acquires slot 2!
    std::fs::write(mock_dir.join("psi_cpu"), "1.50").unwrap();
    let dl_grant2 = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq-build").held_slots < 2 {
        assert!(
            Instant::now() < dl_grant2,
            "job 2 should grant promptly once remote PSI drops below threshold"
        );
        thread::sleep(Duration::from_millis(80));
    }
    std::fs::remove_file(mock_dir.join("hold_remote")).unwrap();
    assert_eq!(wait_job_terminal(&conn, rec_j1.id), "succeeded");
    assert_eq!(wait_job_terminal(&conn, rec_j2.id), "succeeded");
    let dl_zero = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq-build").held_slots != 0 {
        assert!(Instant::now() < dl_zero, "maxq-build slots did not release");
        thread::sleep(Duration::from_millis(50));
    }

    // 5. Cross-host queue isolation:
    //    (a) Full raptor `build` (2/2 held) MUST NOT block `--host maxq --locks maxq-build`.
    let b1_ready = root.join("build-hold-1.json");
    let b2_ready = root.join("build-hold-2.json");
    let mut b1 = ChildGroupGuard::spawn(
        Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "hold",
                "--locks",
                "build",
                "--owner",
                "agy",
                "--ready-file",
                b1_ready.to_str().unwrap(),
            ]),
    );
    let mut b2 = ChildGroupGuard::spawn(
        Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "hold",
                "--locks",
                "build",
                "--owner",
                "agy",
                "--ready-file",
                b2_ready.to_str().unwrap(),
            ]),
    );
    wait_for_file(&b1_ready, 10);
    wait_for_file(&b2_ready, 10);
    assert_eq!(query_resource_entry(&ws, &mut conn, "build").held_slots, 2);

    let out_iso_maxq = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "iso-maxq-while-raptor-full",
            "--peer",
            "codex",
            "--host",
            "maxq",
            "--locks",
            "maxq-build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(out_iso_maxq.status.success());
    let rec_iso_maxq: peerswarm::models::JobRecord =
        serde_json::from_slice(&out_iso_maxq.stdout).unwrap();
    assert_eq!(wait_job_terminal(&conn, rec_iso_maxq.id), "succeeded");
    assert_eq!(
        query_resource_entry(&ws, &mut conn, "build").held_slots,
        2,
        "raptor build slots must remain untouched"
    );
    b1.terminate_and_wait();
    b2.terminate_and_wait();

    //    (b) Full `maxq-build` (2/2 held) MUST NOT block local raptor `build`.
    let m1_ready = root.join("maxq-hold-1.json");
    let m2_ready = root.join("maxq-hold-2.json");
    let mut m1 = ChildGroupGuard::spawn(
        Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "hold",
                "--locks",
                "maxq-build",
                "--owner",
                "codex",
                "--ready-file",
                m1_ready.to_str().unwrap(),
            ]),
    );
    let mut m2 = ChildGroupGuard::spawn(
        Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "hold",
                "--locks",
                "maxq-build",
                "--owner",
                "codex",
                "--ready-file",
                m2_ready.to_str().unwrap(),
            ]),
    );
    wait_for_file(&m1_ready, 10);
    wait_for_file(&m2_ready, 10);
    assert_eq!(query_resource_entry(&ws, &mut conn, "maxq-build").held_slots, 2);

    let out_iso_raptor = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "iso-raptor-while-maxq-full",
            "--peer",
            "agy",
            "--locks",
            "build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(out_iso_raptor.status.success());
    let rec_iso_raptor: peerswarm::models::JobRecord =
        serde_json::from_slice(&out_iso_raptor.stdout).unwrap();
    assert_eq!(wait_job_terminal(&conn, rec_iso_raptor.id), "succeeded");
    assert_eq!(
        query_resource_entry(&ws, &mut conn, "maxq-build").held_slots,
        2,
        "maxq-build slots must remain untouched"
    );
    // N4: ad-hoc `resource hold` (no job) on `maxq-build` must NOT display `@maxq` on the holder!
    let status_adhoc = Command::new(&bin)
        .env("HOME", &scratch_home)
        .args(["--root", root.to_str().unwrap(), "resource", "status"])
        .output()
        .unwrap();
    assert!(status_adhoc.status.success());
    let status_adhoc_txt = String::from_utf8_lossy(&status_adhoc.stdout);
    assert!(
        !status_adhoc_txt.contains("codex@maxq"),
        "N4: ad-hoc hold without job must NOT fabricate @maxq on holder:\n{status_adhoc_txt}"
    );
    m1.terminate_and_wait();
    m2.terminate_and_wait();

    // 6. Extra Review #216 checks:
    //    (a) Local multi-HW job `--locks sparks,gpu0,gpu1` runs locally exactly as before.
    let out_hw_local = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "local-hw-sparks-gpus",
            "--peer",
            "agy",
            "--locks",
            "sparks,gpu0,gpu1",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        out_hw_local.status.success(),
        "local sparks,gpu0,gpu1 job failed: stderr={}",
        String::from_utf8_lossy(&out_hw_local.stderr)
    );
    let rec_hw_local: peerswarm::models::JobRecord =
        serde_json::from_slice(&out_hw_local.stdout).unwrap();
    assert_eq!(wait_job_terminal(&conn, rec_hw_local.id), "succeeded");

    //    (b) `--host maxq` job with NO `--locks` still works cleanly.
    let out_nolock = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "maxq-nolock-ok",
            "--peer",
            "codex",
            "--host",
            "maxq",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        out_nolock.status.success(),
        "--host maxq without --locks failed: stderr={}",
        String::from_utf8_lossy(&out_nolock.stderr)
    );
}

#[test]
fn test_item85_review216_multilock_signal_unreadable_psi_and_worker_cap() {
    use peerswarm::jobs;
    use std::os::fd::AsRawFd;

    let (_tmp, root) = setup_temp_repo();
    std::fs::write(
        root.join("peerswarm.toml"),
        r#"[project]
name = "item85-r2"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[telemetry]
host_aliases = { local = "raptor", oliver = "maxq" }

[github]
enabled = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
yolo = true

[resources]
order = ["sparks", "gpu0", "gpu1", "maxq", "maxq-build", "build"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.maxq-build]
capacity = 2
ssh_host = "maxq"
default_build_jobs = 8
pressure_check = true
max_cpu_psi_avg10 = 10.0
max_mem_psi_avg10 = 5.0

[resources.definitions.build]
capacity = 2
default_build_jobs = 16
"#,
    )
    .unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    let scratch_home = root.join("scratch-home");
    std::fs::create_dir_all(&scratch_home).unwrap();
    let mock_dir = root.join("mock-r2");
    let mock_bin = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();
    std::fs::write(
        mock_bin.join("systemctl"),
        "#!/usr/bin/env bash\necho offline\nexit 1\n",
    )
    .unwrap();
    std::fs::write(
        mock_bin.join("systemd-run"),
        "#!/usr/bin/env bash\necho 'mock systemd-run unavailable' >&2\nexit 1\n",
    )
    .unwrap();
    let ssh_script = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
MOCK_DIR={mock_dir}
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

if [[ "$REMOTE_CMD" == *"PEERSWARM_PSI_PROBE"* ]]; then
    MODE="ok"
    [ -f "$MOCK_DIR/psi_mode" ] && MODE="$(cat "$MOCK_DIR/psi_mode")"
    case "$MODE" in
        high)
            printf 'CPU:some avg10=25.00 avg60=0.00 avg300=0.00 total=1\n'
            printf 'MEM:some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n'
            exit 0
            ;;
        slow)
            touch "$MOCK_DIR/probe_started"
            sleep 5
            printf 'CPU:some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n'
            printf 'MEM:some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n'
            exit 0
            ;;
        missing_cpu)
            printf 'CPU:\nMEM:some avg10=0.50 avg60=0.00 avg300=0.00 total=1\n'
            exit 0
            ;;
        missing_mem)
            printf 'CPU:some avg10=0.50 avg60=0.00 avg300=0.00 total=1\nMEM:\n'
            exit 0
            ;;
        nan)
            printf 'CPU:some avg10=NaN avg60=0.00 avg300=0.00 total=1\n'
            printf 'MEM:some avg10=0.50 avg60=0.00 avg300=0.00 total=1\n'
            exit 0
            ;;
        ssh_err)
            echo "ssh: connect to host $HOST: Connection refused" >&2
            exit 255
            ;;
        *)
            printf 'CPU:some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n'
            printf 'MEM:some avg10=0.00 avg60=0.00 avg300=0.00 total=1\n'
            exit 0
            ;;
    esac
fi
if [[ "$REMOTE_CMD" == *"PEERSWARM_WORKER_COMPAT_PROBE"* ]]; then
    echo '{{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","host_role":"worker","pkg_version":"0.1.0","git_sha":"mock-i85r2"}}'
    exit 0
fi
exit 0
"#,
        mock_dir = serde_json::to_string(mock_dir.to_str().unwrap()).unwrap(),
    );
    std::fs::write(mock_bin.join("ssh"), ssh_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for f in ["ssh", "systemctl", "systemd-run"] {
            std::fs::set_permissions(mock_bin.join(f), std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
    }
    let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let mock_path = format!("{}:{sys_path}", mock_bin.display());

    // 1. [I1] Multi-lock requests combining `pressure_check` resource with any other lock are
    //    refused BEFORE job/ticket rows are written.
    let out_combo_job = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "combo-refused",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--locks",
            "maxq,maxq-build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!out_combo_job.status.success());
    assert!(
        String::from_utf8_lossy(&out_combo_job.stderr)
            .contains("cannot be combined with other locks"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&out_combo_job.stderr)
    );
    let out_combo_res = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "maxq-build,build",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(!out_combo_res.status.success());
    assert!(jobs::list_jobs_raw(&conn, true, None, None).unwrap().is_empty());
    let ticket_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ticket_cnt, 0, "I1 refused multi-lock must write 0 ticket rows");

    //    Also verify a pressure-delayed `maxq-build` ticket NEVER delays `maxq` or `build`!
    std::fs::write(mock_dir.join("psi_mode"), "high").unwrap();
    let mut delayed_mb = ChildGroupGuard::spawn(
        Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "exec",
                "--locks",
                "maxq-build",
                "--wait",
                "15",
                "--",
                "true",
            ]),
    );
    let dl_q = Instant::now() + Duration::from_secs(5);
    while query_resource_entry(&ws, &mut conn, "maxq-build").queued.is_empty() {
        assert!(Instant::now() < dl_q, "expected maxq-build ticket to queue under high PSI");
        thread::sleep(Duration::from_millis(50));
    }
    for unrelated in ["maxq", "build"] {
        let t0 = Instant::now();
        let out_u = Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "exec",
                "--locks",
                unrelated,
                "--wait",
                "3",
                "--",
                "true",
            ])
            .output()
            .unwrap();
        assert!(
            out_u.status.success() && t0.elapsed() < Duration::from_secs(2),
            "I1: pressure-delayed maxq-build must NOT delay '{unrelated}' (elapsed={:?})",
            t0.elapsed()
        );
    }
    delayed_mb.terminate_and_wait();

    // 2. [I2] Signal during slow PSI probe MUST release ticket without granting or starting CMD!
    let _ = std::fs::remove_file(mock_dir.join("probe_started"));
    let cmd_ran_marker = mock_dir.join("cmd_must_not_run");
    let _ = std::fs::remove_file(&cmd_ran_marker);
    std::fs::write(mock_dir.join("psi_mode"), "slow").unwrap();
    let mut sig_child = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "maxq-build",
            "--wait",
            "15",
            "--",
            "touch",
            cmd_ran_marker.to_str().unwrap(),
        ])
        .spawn()
        .unwrap();
    wait_for_file(&mock_dir.join("probe_started"), 5);
    unsafe {
        libc::kill(sig_child.id() as libc::pid_t, libc::SIGTERM);
    }
    let sig_status = sig_child.wait().unwrap();
    assert_eq!(
        sig_status.code(),
        Some(143),
        "I2: SIGTERM during slow PSI probe must exit 143, got {sig_status:?}"
    );
    assert!(
        !cmd_ran_marker.exists(),
        "I2: interrupted PSI probe MUST NEVER grant or start the command!"
    );
    assert_eq!(query_resource_entry(&ws, &mut conn, "maxq-build").held_slots, 0);

    // 3. [I3] Unreadable PSI cases (missing CPU, missing mem, NaN, SSH error) warn with
    //    resource/host/reason, retry 2 times within `--wait`, then grant with warning.
    for (mode, expected_reason) in [
        ("missing_cpu", "CPU PSI"),
        ("missing_mem", "memory PSI"),
        ("nan", "non-finite"),
        ("ssh_err", "ssh exited"),
    ] {
        std::fs::write(mock_dir.join("psi_mode"), mode).unwrap();
        let out_un = Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "exec",
                "--locks",
                "maxq-build",
                "--wait",
                "12",
                "--",
                "true",
            ])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out_un.stderr);
        assert!(
            out_un.status.success(),
            "I3 mode={mode} should grant after bounded retries within --wait, stderr={stderr}"
        );
        assert!(
            stderr.contains("maxq-build")
                && stderr.contains("maxq")
                && stderr.contains(expected_reason)
                && stderr.contains("retry 1/2")
                && stderr.contains("retry 2/2")
                && stderr.contains("granting without pressure verification"),
            "I3 mode={mode} missing expected retry/warning diagnostics:\n{stderr}"
        );
    }

    //    [I3 + N2] Slow/timed-out probe under short `--wait 1`: bounded to remaining wait time,
    //    rechecks deadline before grant, and returns EXIT_WAIT_TIMEOUT (75) without running CMD!
    std::fs::write(mock_dir.join("psi_mode"), "slow").unwrap();
    let t_to = Instant::now();
    let out_to = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "resource",
            "exec",
            "--locks",
            "maxq-build",
            "--wait",
            "1",
            "--",
            "touch",
            cmd_ran_marker.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        out_to.status.code(),
        Some(peerswarm::resource::EXIT_WAIT_TIMEOUT),
        "N2: slow probe past --wait 1 must exit 75, stderr={}",
        String::from_utf8_lossy(&out_to.stderr)
    );
    assert!(
        t_to.elapsed() < Duration::from_secs(4),
        "N2: probe must be bounded to remaining --wait time (elapsed={:?})",
        t_to.elapsed()
    );
    assert!(!cmd_ran_marker.exists(), "N2: timed-out probe must NEVER run CMD");

    // 4. [I4] Nested worker `resource exec --locks build` caps `CARGO_BUILD_JOBS` using the
    //    PARENT's held locks (`maxq-build` -> 8), NOT the borrowed `build` lock (16) or caller 24!
    let worker_root = root.join("worker-node-maxq");
    std::fs::create_dir_all(worker_root.join("peerswarm.state")).unwrap();
    std::fs::copy(root.join("peerswarm.toml"), worker_root.join("peerswarm.toml")).unwrap();
    std::fs::write(
        worker_root.join("peerswarm.state/host.toml"),
        "host_role = \"worker\"\nhost_name = \"maxq\"\ncoordinator_host = \"raptor\"\n",
    )
    .unwrap();
    let claim_dir = root.join("worker-claim");
    std::fs::create_dir_all(&claim_dir).unwrap();
    std::fs::write(claim_dir.join("active_fence"), "99:7\n").unwrap();
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(claim_dir.join("launch.lock"))
        .unwrap();
    assert_eq!(unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }, 0);

    for (input_jobs, expected_jobs) in [("24", "8"), ("4", "4")] {
        let out_w = Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PEERSWARM_HOST_ROLE", "worker")
            .env("PEERSWARM_REMOTE_HOST", "maxq")
            .env("PEERSWARM_REMOTE_FENCE_ID", "99:7")
            .env("PEERSWARM_REMOTE_CLAIM_DIR", &claim_dir)
            .env("PEERSWARM_LOCKS_HELD", "maxq-build")
            .env("PEERSWARM_PARENT_ALLOC_SLOTS", r#"{"maxq-build":[0]}"#)
            .env("PEERSWARM_PARENT_EXCLUSIVE", "0")
            .env("CARGO_BUILD_JOBS", input_jobs)
            .args([
                "--root",
                worker_root.to_str().unwrap(),
                "resource",
                "exec",
                "--locks",
                "build",
                "--",
                "bash",
                "-c",
                "printf 'CBJ=%s\n' \"${CARGO_BUILD_JOBS:-unset}\"",
            ])
            .output()
            .unwrap();
        assert!(
            out_w.status.success(),
            "I4 worker exec failed (input={input_jobs}): stderr={}",
            String::from_utf8_lossy(&out_w.stderr)
        );
        let stdout = String::from_utf8_lossy(&out_w.stdout);
        assert_eq!(
            stdout.trim(),
            format!("CBJ={expected_jobs}"),
            "I4 worker must cap CARGO_BUILD_JOBS using parent's maxq-build (8), not build (16) or {input_jobs}: stdout={stdout:?}"
        );
    }
    drop(lock_file);
}

#[test]
fn test_item86_job_output_routed_only_to_log_file_not_journald_across_modes() {
    use peerswarm::jobs;

    let (_tmp, root) = setup_temp_repo();
    std::fs::write(
        root.join("peerswarm.toml"),
        r#"[project]
name = "item86-demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[github]
enabled = false

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
yolo = true

[resources]
order = ["maxq", "build"]

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.build]
capacity = 2
"#,
    )
    .unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    // Mock `systemctl`, `systemd-run`, and `ssh` that faithfully emulate systemd's default
    // `StandardOutput=journal` / `StandardError=journal` (capturing unit stdout+stderr into a
    // journald log file) vs `--wait --pipe` (streaming stdout+stderr to the caller pipe).
    let mock_dir = root.join("mock-item86");
    let mock_bin = mock_dir.join("bin");
    let remote_units_dir = mock_dir.join("remote-units");
    std::fs::create_dir_all(&mock_bin).unwrap();
    std::fs::create_dir_all(&remote_units_dir).unwrap();

    let mock_systemctl = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
if [ "${{1:-}}" = "--user" ] && [ "${{2:-}}" = "is-system-running" ]; then
    echo "running"
    exit 0
fi
if [ "${{1:-}}" = "--user" ] && [ "${{2:-}}" = "show" ]; then
    if [[ "$*" == *"MainPID"* ]]; then
        echo "0"
    else
        printf 'LoadState=not-found\nActiveState=inactive\nSubState=dead\n'
    fi
    exit 0
fi
exit 0
"#
    );
    std::fs::write(mock_bin.join("systemctl"), mock_systemctl).unwrap();

    let mock_srun = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
MOCK_DIR={mock_dir}
WAIT_PIPE=0
UNIT=""
WORKDIR=""
ENV_ARGS=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --user|--collect|--expand-environment=no) shift ;;
        --wait|--pipe) WAIT_PIPE=1; shift ;;
        --unit) UNIT="$2"; shift 2 ;;
        --unit=*) UNIT="${{1#--unit=}}"; shift ;;
        --working-directory) WORKDIR="$2"; shift 2 ;;
        --working-directory=*) WORKDIR="${{1#--working-directory=}}"; shift ;;
        --description) shift 2 ;;
        --description=*) shift ;;
        --property) shift 2 ;;
        --property=*) shift ;;
        --setenv=*) ENV_ARGS+=("${{1#--setenv=}}"); shift ;;
        --) shift; break ;;
        -*) shift ;;
        *) break ;;
    esac
done
[ -n "$WORKDIR" ] && cd "$WORKDIR"
if [ "$WAIT_PIPE" -eq 1 ]; then
    # `--wait --pipe`: passes stdout/stderr directly to caller pipe (bypasses journald)
    exec env "${{ENV_ARGS[@]}}" "$@" 9>&-
else
    # Default systemd-run unit: stdout+stderr go to journald!
    JOURNAL_FILE="${{PEERSWARM_MOCK_JOURNAL_FILE:-$MOCK_DIR/journald-${{UNIT:-default}}.log}}"
    if [ "${{PEERSWARM_MOCK_SYNC_UNIT:-0}}" = "1" ]; then
        env "${{ENV_ARGS[@]}}" "$@" 9>&- >>"$JOURNAL_FILE" 2>&1
        exit $?
    else
        ( env "${{ENV_ARGS[@]}}" "$@" 9>&- ) >>"$JOURNAL_FILE" 2>&1 </dev/null &
        exit 0
    fi
fi
"#,
        mock_dir = serde_json::to_string(mock_dir.to_str().unwrap()).unwrap(),
    );
    std::fs::write(mock_bin.join("systemd-run"), mock_srun).unwrap();

    let mock_ssh = format!(
        r#"#!/usr/bin/env bash
set -uo pipefail
MOCK_DIR={mock_dir}
REMOTE_UNITS={remote_units}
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
if [[ "$REMOTE_CMD" == *"PEERSWARM_LAYOUT_PROBE"* ]]; then
    printf 'REMOTE_UNITS_DIR=%s\n' "$REMOTE_UNITS"
    exit 0
fi
if [[ "$REMOTE_CMD" == *"systemctl --user show "* ]]; then
    printf 'LoadState=not-found\nActiveState=inactive\nSubState=dead\n'
    exit 0
fi
if [[ "$REMOTE_CMD" == *"FENCED_QUIESCENT"* ]]; then
    echo "FENCED_QUIESCENT"
    exit 0
fi
# Execute the exact generated remote command using our mock `systemd-run` on PATH!
PEERSWARM_MOCK_JOURNAL_FILE="$MOCK_DIR/remote-journald.log" \
PEERSWARM_MOCK_SYNC_UNIT=1 \
    bash -c "$REMOTE_CMD"
"#,
        mock_dir = serde_json::to_string(mock_dir.to_str().unwrap()).unwrap(),
        remote_units = serde_json::to_string(remote_units_dir.to_str().unwrap()).unwrap(),
    );
    std::fs::write(mock_bin.join("ssh"), mock_ssh).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for f in ["systemctl", "systemd-run", "ssh"] {
            std::fs::set_permissions(mock_bin.join(f), std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
        std::os::unix::fs::symlink(&bin, mock_bin.join("peerswarm")).unwrap();
    }
    let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let mock_path = format!("{}:{sys_path}", mock_bin.display());

    let wait_terminal = |conn: &rusqlite::Connection, jid: i64| -> peerswarm::models::JobRecord {
        let dl = Instant::now() + Duration::from_secs(20);
        loop {
            let rec = jobs::get_job(conn, jid).unwrap();
            if matches!(rec.status.as_str(), "succeeded" | "failed" | "stopped") {
                return rec;
            }
            assert!(
                Instant::now() < dl,
                "timed out waiting for job #{jid} (status={})",
                rec.status
            );
            thread::sleep(Duration::from_millis(50));
        }
    };

    // 1. LOCAL JOB emitting 12,000 lines (10,000 stdout + 2,000 stderr):
    //    Log file MUST contain all 12,000 lines (zero lost/duplicated), while journald receives
    //    ONLY compact start/finished lifecycle lines (<= 4 lines, ZERO payload lines)!
    let local_journal = mock_dir.join("local-flood-journald.log");
    let out_local = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_MOCK_JOURNAL_FILE", &local_journal)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "flood-local",
            "--peer",
            "agy",
            "--",
            "bash",
            "-c",
            "seq -f 'OUT-%05g' 1 10000; seq -f 'ERR-%05g' 1 2000 >&2",
        ])
        .output()
        .unwrap();
    assert!(
        out_local.status.success(),
        "local flood job run failed: stderr={}",
        String::from_utf8_lossy(&out_local.stderr)
    );
    let rec_local: peerswarm::models::JobRecord = serde_json::from_slice(&out_local.stdout).unwrap();
    let done_local = wait_terminal(&conn, rec_local.id);
    assert_eq!(done_local.status, "succeeded");
    assert_eq!(done_local.exit_code, Some(0));

    let local_log_path = jobs::resolve_local_log_path(&ws, &done_local).unwrap();
    let local_log_txt = std::fs::read_to_string(&local_log_path).unwrap();
    let out_count = local_log_txt.lines().filter(|l| l.starts_with("OUT-")).count();
    let err_count = local_log_txt.lines().filter(|l| l.starts_with("ERR-")).count();
    assert_eq!(out_count, 10_000, "local log must retain all 10,000 stdout lines");
    assert_eq!(err_count, 2_000, "local log must retain all 2,000 stderr lines");
    assert!(local_log_txt.contains("OUT-00001") && local_log_txt.contains("OUT-10000"));
    assert!(local_log_txt.contains("ERR-00001") && local_log_txt.contains("ERR-02000"));

    let local_j_txt = std::fs::read_to_string(&local_journal).unwrap();
    let local_j_lines: Vec<&str> = local_j_txt.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        local_j_lines.len() <= 4,
        "local journald must contain ONLY compact lifecycle lines (got {} lines):\n{local_j_txt}",
        local_j_lines.len()
    );
    assert!(local_j_txt.contains("started "), "journald missing started line: {local_j_txt}");
    assert!(local_j_txt.contains("finished ") && local_j_txt.contains("exit=0"), "journald missing finished line: {local_j_txt}");
    assert!(!local_j_txt.contains("OUT-") && !local_j_txt.contains("ERR-"), "journald leaked verbose payload!");

    // `peerswarm job logs` still serves the live log tail cleanly!
    let logs_tail = jobs::read_job_logs(&ws, &conn, &done_local.id.to_string(), 5).unwrap();
    assert!(logs_tail.contains("ERR-02000"), "read_job_logs missing tail: {logs_tail}");

    // 2. LOCAL CRASH / NON-ZERO EXIT (exit 42): crash stderr stays in log file, exit code 42
    //    preserved, journald gets only compact lifecycle lines (`exit=42`).
    let crash_journal = mock_dir.join("local-crash-journald.log");
    let out_crash = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_MOCK_JOURNAL_FILE", &crash_journal)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "crash-local",
            "--peer",
            "agy",
            "--",
            "bash",
            "-c",
            "echo CRASH_STDERR_DETAIL >&2; exit 42",
        ])
        .output()
        .unwrap();
    assert!(out_crash.status.success());
    let rec_crash: peerswarm::models::JobRecord = serde_json::from_slice(&out_crash.stdout).unwrap();
    let done_crash = wait_terminal(&conn, rec_crash.id);
    assert_eq!(done_crash.status, "failed");
    assert_eq!(done_crash.exit_code, Some(42));
    let crash_log = std::fs::read_to_string(jobs::resolve_local_log_path(&ws, &done_crash).unwrap()).unwrap();
    assert!(crash_log.contains("CRASH_STDERR_DETAIL"), "crash stderr missing from log file");
    let crash_j = std::fs::read_to_string(&crash_journal).unwrap();
    assert!(crash_j.contains("exit=42"), "journald missing exit=42: {crash_j}");
    assert!(!crash_j.contains("CRASH_STDERR_DETAIL"), "journald leaked stderr payload: {crash_j}");

    // 3. REMOTE DIRECT JOB (`--host maxq`, no `--locks`) emitting 12,000 lines:
    //    Remote log file has ALL 12,000 lines; remote journald has ONLY compact start/finished lines!
    let remote_journal = mock_dir.join("remote-journald.log");
    let _ = std::fs::remove_file(&remote_journal);
    let out_rd = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "flood-remote-direct",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--workdir",
            root.to_str().unwrap(),
            "--",
            "bash",
            "-c",
            "seq -f 'RDIR-%05g' 1 12000",
        ])
        .output()
        .unwrap();
    assert!(
        out_rd.status.success(),
        "remote_direct flood job failed: stderr={}",
        String::from_utf8_lossy(&out_rd.stderr)
    );
    let rec_rd: peerswarm::models::JobRecord = serde_json::from_slice(&out_rd.stdout).unwrap();
    let rd_log_path = rec_rd.log_path.split_once(':').unwrap().1;
    let rd_log_txt = std::fs::read_to_string(rd_log_path).unwrap();
    let rd_count = rd_log_txt.lines().filter(|l| l.starts_with("RDIR-")).count();
    assert_eq!(rd_count, 12_000, "remote_direct log must retain all 12,000 lines");
    let rd_j_txt = std::fs::read_to_string(&remote_journal).unwrap();
    let rd_j_lines: Vec<&str> = rd_j_txt.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        rd_j_lines.len() <= 4,
        "remote_direct journald must contain ONLY compact lifecycle lines (got {}):\n{rd_j_txt}",
        rd_j_lines.len()
    );
    assert!(rd_j_txt.contains("started ") && rd_j_txt.contains("finished ") && rd_j_txt.contains("exit=0"));
    assert!(!rd_j_txt.contains("RDIR-"), "remote_direct journald leaked verbose payload!");

    // 4. REMOTE SUPERVISED JOB (`--host maxq --locks maxq`) emitting 12,000 lines:
    //    Both coordinator log AND remote log contain all 12,000 lines; coordinator journald AND
    //    remote journald receive ZERO payload lines; lease is cleanly released!
    let rsup_journal = mock_dir.join("rsup-coord-journald.log");
    let _ = std::fs::remove_file(&remote_journal);
    let out_rsup = Command::new(&bin)
        .env("PATH", &mock_path)
        .env("PEERSWARM_MOCK_JOURNAL_FILE", &rsup_journal)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "flood-remote-sup",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--locks",
            "maxq",
            "--workdir",
            root.to_str().unwrap(),
            "--",
            "bash",
            "-c",
            "seq -f 'RSUP-%05g' 1 12000",
        ])
        .output()
        .unwrap();
    assert!(
        out_rsup.status.success(),
        "remote_supervised flood job failed: stderr={}",
        String::from_utf8_lossy(&out_rsup.stderr)
    );
    let rec_rsup: peerswarm::models::JobRecord = serde_json::from_slice(&out_rsup.stdout).unwrap();
    let done_rsup = wait_terminal(&conn, rec_rsup.id);
    assert_eq!(done_rsup.status, "succeeded");

    let rsup_local_log = std::fs::read_to_string(jobs::resolve_local_log_path(&ws, &done_rsup).unwrap()).unwrap();
    assert_eq!(
        rsup_local_log.lines().filter(|l| l.starts_with("RSUP-")).count(),
        12_000,
        "remote_supervised coordinator log must retain all 12,000 lines"
    );
    let rsup_remote_log_path = remote_units_dir.join(format!(
        "{}.log",
        done_rsup.unit_name.trim_end_matches(".service")
    ));
    let rsup_remote_log = std::fs::read_to_string(&rsup_remote_log_path).unwrap();
    assert_eq!(
        rsup_remote_log.lines().filter(|l| l.starts_with("RSUP-")).count(),
        12_000,
        "remote_supervised remote log must retain all 12,000 lines"
    );
    let rsup_j_txt = std::fs::read_to_string(&rsup_journal).unwrap();
    let rsup_j_lines: Vec<&str> = rsup_j_txt.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        rsup_j_lines.len() <= 4,
        "remote_supervised coordinator journald must contain ONLY compact lifecycle lines (got {}):\n{rsup_j_txt}",
        rsup_j_lines.len()
    );
    assert!(!rsup_j_txt.contains("RSUP-"), "remote_supervised coordinator journald leaked verbose payload!");
    assert!(
        !remote_journal.exists(),
        "remote_supervised (--wait --pipe) must NOT write to remote journald"
    );
    let dl_rel = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq").held_slots != 0 {
        assert!(Instant::now() < dl_rel, "maxq lease not released after remote_supervised flood");
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn test_item91_merge_closes_item_cli_migration_and_multi_merge() {
    use std::process::Command;

    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let bin = env!("CARGO_BIN_EXE_peerswarm");

    let run_cli = |args: &[&str]| -> std::process::Output {
        Command::new(bin)
            .arg("--root")
            .arg(&root)
            .args(args)
            .env("PEERSWARM_PEER", "agy")
            .output()
            .expect("spawn peerswarm")
    };

    // 1. Create an active item and move it to in_progress.
    let conn = open_workspace_db(&ws).unwrap();
    assert_eq!(
        peerswarm::db::get_meta(&conn, "version").as_deref(),
        Some(peerswarm::db::SCHEMA_VERSION)
    );
    let it = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Multi-PR MLA serving",
            body: "Multiple PRs belong to this item",
            kind: "feature",
            priority: "p1",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("claude"),
            created_by: "claude",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    pm::update_item(
        &conn,
        it.id,
        pm::UpdateItemInput {
            status: Some("in_progress"),
            actor: "claude",
            ..Default::default()
        },
    )
    .unwrap();

    // 2. CLI: --closes-item without --item fails closed.
    let bad = run_cli(&[
        "merge",
        "enqueue",
        "--branch",
        "work/claude/no-item",
        "--closes-item",
    ]);
    assert!(
        !bad.status.success(),
        "--closes-item without --item must fail"
    );
    let bad_err = String::from_utf8_lossy(&bad.stderr);
    assert!(
        bad_err.contains("--closes-item requires --item"),
        "unexpected stderr: {bad_err}"
    );

    // 3. CLI: default enqueue (no --closes-item) persists closes_item=false and prints it.
    let item_str = it.id.to_string();
    let enq1 = run_cli(&[
        "merge",
        "enqueue",
        "--item",
        &item_str,
        "--branch",
        "work/claude/kv-names",
        "--peer",
        "claude",
        "--review-tier",
        "fast",
        "--summary",
        "Part 1: KV names",
    ]);
    assert!(
        enq1.status.success(),
        "enqueue 1 failed: {}",
        String::from_utf8_lossy(&enq1.stderr)
    );
    let enq1_out = String::from_utf8_lossy(&enq1.stdout);
    assert!(
        enq1_out.contains(&format!("item=#{}", it.id)) && enq1_out.contains("closes_item=false"),
        "enqueue output must show linked item and closes_item=false: {enq1_out}"
    );
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "review");

    // merge show + merge list (human & JSON) expose closes_item=false.
    let list_json = run_cli(&["--json", "merge", "list"]);
    assert!(list_json.status.success());
    let list_val: serde_json::Value =
        serde_json::from_slice(&list_json.stdout).expect("parse merge list json");
    let m1_id = list_val[0]["id"].as_i64().unwrap();
    assert_eq!(list_val[0]["closes_item"], serde_json::json!(false));

    let show_human = run_cli(&["merge", "show", &m1_id.to_string()]);
    assert!(show_human.status.success());
    let show_out = String::from_utf8_lossy(&show_human.stdout);
    assert!(
        show_out.contains(&format!("item=#{}", it.id)) && show_out.contains("closes_item=false"),
        "merge show output must display item and closes_item: {show_out}"
    );

    let list_human = run_cli(&["merge", "list"]);
    assert!(list_human.status.success());
    let list_out = String::from_utf8_lossy(&list_human.stdout);
    assert!(
        list_out.contains(&format!("item=#{}", it.id)) && list_out.contains("closes_item=false"),
        "merge list output must display item and closes_item: {list_out}"
    );

    // 4. Landing partial merge #1 must NOT close the item (returns review -> in_progress).
    let land1 = run_cli(&[
        "merge",
        "set-status",
        &m1_id.to_string(),
        "--status",
        "merged",
        "--actor",
        "agy",
        "--note",
        "partial landed",
    ]);
    assert!(
        land1.status.success(),
        "set-status merged failed: {}",
        String::from_utf8_lossy(&land1.stderr)
    );
    let land1_out = String::from_utf8_lossy(&land1.stdout);
    assert!(
        land1_out.contains(&format!("item=#{}", it.id))
            && land1_out.contains("closes_item=false")
            && land1_out.contains("remains in_progress"),
        "land output must show linked item stays open: {land1_out}"
    );
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "in_progress");

    // 5. Multi-merge item: enqueue M2 (partial), M3 (extra rejected), and M4 (--closes-item).
    let enq2 = run_cli(&[
        "--json",
        "merge",
        "enqueue",
        "--item",
        &item_str,
        "--branch",
        "work/claude/mla-part2",
        "--peer",
        "claude",
        "--review-tier",
        "fast",
        "--summary",
        "Part 2",
    ]);
    assert!(enq2.status.success());
    let m2_id = serde_json::from_slice::<serde_json::Value>(&enq2.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();

    let enq3 = run_cli(&[
        "--json",
        "merge",
        "enqueue",
        "--item",
        &item_str,
        "--branch",
        "work/claude/mla-alt",
        "--peer",
        "claude",
        "--review-tier",
        "fast",
        "--summary",
        "Alt experiment",
    ]);
    assert!(enq3.status.success());
    let m3_id = serde_json::from_slice::<serde_json::Value>(&enq3.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();

    let enq4 = run_cli(&[
        "--json",
        "merge",
        "enqueue",
        "--item",
        &item_str,
        "--branch",
        "work/claude/mla-final",
        "--peer",
        "claude",
        "--review-tier",
        "fast",
        "--closes-item",
        "--summary",
        "Final closing PR",
    ]);
    assert!(enq4.status.success());
    let m4_val: serde_json::Value = serde_json::from_slice(&enq4.stdout).unwrap();
    let m4_id = m4_val["id"].as_i64().unwrap();
    assert_eq!(m4_val["closes_item"], serde_json::json!(true));
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "review");

    // Landing M2 (closes_item=false) while M3/M4 are active keeps item in review (not done).
    assert!(run_cli(&[
        "merge",
        "set-status",
        &m2_id.to_string(),
        "--status",
        "merged",
        "--actor",
        "agy",
    ])
    .status
    .success());
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "review");

    // Rejecting M3 while M4 is still active keeps item in review.
    assert!(run_cli(&[
        "merge",
        "set-status",
        &m3_id.to_string(),
        "--status",
        "rejected",
        "--actor",
        "agy",
    ])
    .status
    .success());
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "review");

    // Landing M4 (--closes-item) closes item -> done and prints confirmation.
    let land4 = run_cli(&[
        "merge",
        "set-status",
        &m4_id.to_string(),
        "--status",
        "merged",
        "--actor",
        "agy",
    ]);
    assert!(land4.status.success());
    let land4_out = String::from_utf8_lossy(&land4.stdout);
    assert!(
        land4_out.contains("closes_item=true")
            && land4_out.contains(&format!("closed linked item #{} -> done", it.id)),
        "closing land output must confirm item closed: {land4_out}"
    );
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "done");

    // 6. Rejecting a merge on an already-done or cancelled item leaves its status untouched.
    let enq_late = run_cli(&[
        "--json",
        "merge",
        "enqueue",
        "--item",
        &item_str,
        "--branch",
        "work/claude/late-dup",
        "--peer",
        "claude",
        "--review-tier",
        "fast",
    ]);
    assert!(enq_late.status.success());
    let m_late_id = serde_json::from_slice::<serde_json::Value>(&enq_late.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "done");
    assert!(run_cli(&[
        "merge",
        "set-status",
        &m_late_id.to_string(),
        "--status",
        "rejected",
        "--actor",
        "agy",
    ])
    .status
    .success());
    assert_eq!(pm::get_item(&conn, it.id).unwrap().status, "done");

    let cancelled = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Cancelled item",
            body: "",
            kind: "task",
            priority: "p3",
            tier: "fast",
            milestone: None,
            parent_id: None,
            owner_peer: Some("codex"),
            created_by: "codex",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    pm::update_item(
        &conn,
        cancelled.id,
        pm::UpdateItemInput {
            status: Some("cancelled"),
            actor: "agy",
            ..Default::default()
        },
    )
    .unwrap();
    let m_canc = merge::enqueue_merge(
        &conn,
        Some(cancelled.id),
        "work/codex/cancelled-br",
        "dev",
        None,
        "codex",
        "stale",
        None,
    )
    .unwrap();
    assert_eq!(pm::get_item(&conn, cancelled.id).unwrap().status, "cancelled");
    merge::set_merge_status(&conn, m_canc.id, "rejected", "agy", None, None, None).unwrap();
    assert_eq!(pm::get_item(&conn, cancelled.id).unwrap().status, "cancelled");

    // 7. Rejecting the sole active merge on a review item returns it to in_progress.
    let review_it = pm::create_item(
        &conn,
        pm::CreateItemInput {
            title: "Review item rejected",
            body: "",
            kind: "bug",
            priority: "p2",
            tier: "standard",
            milestone: None,
            parent_id: None,
            owner_peer: Some("agy"),
            created_by: "agy",
            branch: None,
            labels: "",
            gh_issue_number: None,
            gh_pr_number: None,
        },
    )
    .unwrap();
    let m_rev = merge::enqueue_merge(
        &conn,
        Some(review_it.id),
        "work/agy/needs-fix",
        "dev",
        None,
        "agy",
        "try 1",
        None,
    )
    .unwrap();
    assert_eq!(pm::get_item(&conn, review_it.id).unwrap().status, "review");
    merge::set_merge_status(&conn, m_rev.id, "rejected", "agy", Some("fix"), None, None).unwrap();
    assert_eq!(pm::get_item(&conn, review_it.id).unwrap().status, "in_progress");
}

#[test]
fn test_colab_item51_fixes_1_2_3_pre_snapshot_zero_cu_on_no_endpoint_and_external_alert() {
    use peerswarm::colab;

    let (_tmp, root) = setup_temp_repo();
    let cfg_path = root.join("peerswarm.toml");
    let mut cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    cfg_txt.push_str(
        r#"
[colab]
enabled = true
default_gpu = "T4"
max_concurrent_jobs = 1
default_cu_cap = 5.0
default_max_run_secs = 60
provision_timeout_secs = 5
orphan_grace_secs = 120
monitor_poll_secs = 1
"#,
    );
    std::fs::write(&cfg_path, cfg_txt).unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    let scratch_home = root.join("scratch-home");
    std::fs::create_dir_all(&scratch_home).unwrap();
    let mock_dir = root.join("mock-colab-fixes123");
    let mock_bin = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();
    std::fs::write(
        mock_bin.join("systemctl"),
        "#!/usr/bin/env bash\necho offline\nexit 1\n",
    )
    .unwrap();
    std::fs::write(
        mock_bin.join("systemd-run"),
        "#!/usr/bin/env bash\necho 'mock systemd-run unavailable' >&2\nexit 1\n",
    )
    .unwrap();

    // Pre-seed an unrelated external session burning 11.20 CU/hr
    let state_file = mock_dir.join("state.json");
    let write_state = |val: serde_json::Value| {
        std::fs::write(&state_file, serde_json::to_string_pretty(&val).unwrap()).unwrap();
    };
    write_state(serde_json::json!({
        "balance_cu": 500.0,
        "balance_drop_per_usage": 2.5,
        "usage_rate_cu_hr": 11.20,
        "new_mode": "err_503",
        "sessions": {
            "m-s-ext-pre": { "name": "ext-nb-1", "hardware": "G4 (96 GB)" }
        }
    }));

    let mock_colab = format!(
        r#"#!/usr/bin/env python3
import json, os, sys, time

STATE_PATH = {state_path}
LOG_PATH = {log_path}

def load_state():
    with open(STATE_PATH) as f:
        return json.load(f)

def save_state(st):
    with open(STATE_PATH + ".tmp", "w") as f:
        json.dump(st, f)
    os.replace(STATE_PATH + ".tmp", STATE_PATH)

args = sys.argv[1:]
cfg = None
rest = []
i = 0
while i < len(args):
    if args[i] == "--config" and i + 1 < len(args):
        cfg = args[i + 1]
        i += 2
    else:
        rest.append(args[i])
        i += 1

sub = rest[0] if rest else ""
with open(LOG_PATH, "a") as f:
    f.write(json.dumps({{"sub": sub, "args": rest, "cfg": cfg}}) + "\n")

st = load_state()

if sub == "usage":
    bal = float(st.get("balance_cu", 500.0))
    drop = float(st.get("balance_drop_per_usage", 0.0))
    if drop > 0.0:
        st["balance_cu"] = max(0.0, bal - drop)
        save_state(st)
    rate = float(st.get("usage_rate_cu_hr", 0.0))
    n = len(st.get("sessions", {{}}))
    print(f"Current balance: {{bal:.2f}} compute units")
    print(f"Usage rate: {{rate:.2f}}/hr")
    print(f"Active assignments: {{n}}")
    sys.exit(0)

if sub == "sessions":
    sess = st.get("sessions", {{}})
    if not sess:
        print("[colab] No active sessions found on server.")
        sys.exit(0)
    for ep, info in sess.items():
        print(f"[{{info['name']}}] {{ep}} | Hardware: {{info['hardware']}} | Shape: STANDARD | Variant: GPU")
    sys.exit(0)

if sub == "new":
    mode = st.get("new_mode", "err_503")
    if mode == "err_503":
        sys.stderr.write("HTTPError: 503 Service Unavailable (no G4 capacity)\n")
        sys.exit(1)
    elif mode == "timeout_clean":
        time.sleep(10)
        sys.exit(1)
    elif mode == "timeout_leak":
        st.setdefault("sessions", {{}})["m-s-leaked-new"] = {{
            "name": "?",
            "hardware": "T4 (16 GB)"
        }}
        save_state(st)
        time.sleep(10)
        sys.exit(1)
    sys.exit(1)

if sub == "stop":
    sys.stderr.write("unexpected stop called\n")
    sys.exit(1)

sys.exit(0)
"#,
        state_path = serde_json::to_string(state_file.to_str().unwrap()).unwrap(),
        log_path = serde_json::to_string(mock_dir.join("calls.jsonl").to_str().unwrap()).unwrap(),
    );
    std::fs::write(mock_bin.join("colab"), mock_colab).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for f in ["colab", "systemctl", "systemd-run"] {
            std::fs::set_permissions(mock_bin.join(f), std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
    }
    let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let mock_path = format!("{}:{sys_path}", mock_bin.display());

    let fetch_colab_row = |jid: i64| -> (String, Option<String>, bool, Option<f64>) {
        conn.query_row(
            "SELECT state, stop_reason, teardown_verified, cu_spent FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![jid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0, r.get(3)?)),
        )
        .unwrap()
    };

    // 1. Fix 1 + Fix 2 (`503` rejection while pre-existing external session is burning CU):
    //    MUST mark `failed` + `teardown_verified = true` (slot NOT wedged!), `stop_reason = provision_503_unavailable`,
    //    `cu_spent == 0.0` (external balance drop NOT attributed to this job!), and external session untouched!
    let r_503 = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "colab-503-ext-running",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "5",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        r_503.status.success(),
        "job run 503 failed to launch: stderr={}",
        String::from_utf8_lossy(&r_503.stderr)
    );
    let jid_503 = serde_json::from_slice::<serde_json::Value>(&r_503.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let _ = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &jid_503.to_string(),
            "--timeout",
            "40",
        ])
        .output()
        .unwrap();
    let (st_503, reason_503, ver_503, cu_503) = fetch_colab_row(jid_503);
    assert_eq!(st_503, "failed", "503 with zero new endpoints must not wedge teardown_unverified");
    assert!(ver_503, "Fix 1: pre-existing external session must not fail teardown verification");
    assert_eq!(reason_503.as_deref(), Some("provision_503_unavailable"));
    assert_eq!(
        cu_503,
        Some(0.0),
        "Fix 2: background CU burn from external session must NOT be attributed when endpoint is None"
    );

    // 2. Fix 1 + Fix 2 (`provision_timeout` with zero new endpoints while external session burns CU):
    //    Slot was freed by job 1 (`max_concurrent_jobs = 1`), so job 2 launches immediately,
    //    times out cleanly with `teardown_verified = true` and `cu_spent == 0.0`!
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "balance_drop_per_usage": 3.0,
        "usage_rate_cu_hr": 11.20,
        "new_mode": "timeout_clean",
        "sessions": {
            "m-s-ext-pre": { "name": "ext-nb-1", "hardware": "G4 (96 GB)" }
        }
    }));
    let r_to = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "colab-timeout-clean",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "5",
            "--provision-timeout",
            "1",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(
        r_to.status.success(),
        "job 2 should not be blocked by job 1: stderr={}",
        String::from_utf8_lossy(&r_to.stderr)
    );
    let jid_to = serde_json::from_slice::<serde_json::Value>(&r_to.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let _ = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &jid_to.to_string(),
            "--timeout",
            "40",
        ])
        .output()
        .unwrap();
    let (st_to, reason_to, ver_to, cu_to) = fetch_colab_row(jid_to);
    assert_eq!(st_to, "failed");
    assert!(ver_to, "Fix 1: clean provision_timeout with zero new endpoints must verify cleanly");
    assert_eq!(reason_to.as_deref(), Some("provision_timeout"));
    assert_eq!(cu_to, Some(0.0), "Fix 2: provision_timeout with endpoint=None must record 0.0 CU");

    // 3. Fix 1b + 1c: When `colab new` DOES leak a NEW `[?]` endpoint alongside pre-existing `ext-nb-1`,
    //    it MUST fail closed into `teardown_unverified`! Then once `m-s-leaked-new` is removed (while
    //    `ext-nb-1` remains active!), `peerswarm colab reap` clears `teardown_unverified` cleanly and
    //    leaves `ext-nb-1` 100% untouched!
    write_state(serde_json::json!({
        "balance_cu": 480.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.20,
        "new_mode": "timeout_leak",
        "sessions": {
            "m-s-ext-pre": { "name": "ext-nb-1", "hardware": "G4 (96 GB)" }
        }
    }));
    let r_leak = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "colab-timeout-real-leak",
            "--peer",
            "agy",
            "--lane",
            "colab",
            "--cu-cap",
            "5",
            "--provision-timeout",
            "1",
            "--",
            "true",
        ])
        .output()
        .unwrap();
    assert!(r_leak.status.success());
    let jid_leak = serde_json::from_slice::<serde_json::Value>(&r_leak.stdout).unwrap()["id"]
        .as_i64()
        .unwrap();
    let _ = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "wait",
            &jid_leak.to_string(),
            "--timeout",
            "20",
        ])
        .output()
        .unwrap();
    let (st_leak, _, ver_leak, _) = fetch_colab_row(jid_leak);
    assert_eq!(st_leak, "teardown_unverified", "NEW leaked endpoint MUST fail closed!");
    assert!(!ver_leak);

    // Clear ONLY the leaked endpoint (`ext-nb-1` stays active!), then run `peerswarm colab reap`
    write_state(serde_json::json!({
        "balance_cu": 480.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.20,
        "new_mode": "err_503",
        "sessions": {
            "m-s-ext-pre": { "name": "ext-nb-1", "hardware": "G4 (96 GB)" }
        }
    }));
    let reap_out = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "--json", "colab", "reap"])
        .output()
        .unwrap();
    assert!(
        reap_out.status.success(),
        "colab reap failed: stderr={}",
        String::from_utf8_lossy(&reap_out.stderr)
    );
    let rep1: colab::ColabPollReport = serde_json::from_slice(&reap_out.stdout).unwrap();
    // Review #241 I2: Poll 1 records check 1 for endpointless dead job and keeps teardown_verified=0!
    assert!(
        !rep1.reconciled_absent_jobs.contains(&jid_leak),
        "Review #241 I2: single clean poll must NOT reconcile endpointless job yet: {rep1:?}"
    );
    let (_, _, ver_leak_after_1, _) = fetch_colab_row(jid_leak);
    assert!(!ver_leak_after_1, "teardown_verified must stay false after only 1 clean poll");

    // Advance check-1 timestamp past the 15s recheck delay, then run poll 2 -> now confirms!
    let past_ts = (chrono::Utc::now() - chrono::Duration::seconds(20)).to_rfc3339();
    peerswarm::db::set_meta(&conn, &format!("colab_absent_check1:{jid_leak}"), &past_ts).unwrap();
    let reap_out_confirm = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "--json", "colab", "reap"])
        .output()
        .unwrap();
    assert!(reap_out_confirm.status.success());
    let rep1_confirm: colab::ColabPollReport =
        serde_json::from_slice(&reap_out_confirm.stdout).unwrap();
    assert!(
        rep1_confirm.reconciled_absent_jobs.contains(&jid_leak),
        "Fix 1 + Review #241 I2: second clean poll after delay must reconcile stale teardown_unverified: {rep1_confirm:?}"
    );
    let (_, _, ver_leak_after, _) = fetch_colab_row(jid_leak);
    assert!(ver_leak_after, "teardown_verified should now be true");

    // 4. Fix 3: Immediate unknown/external session alert within 1 poll, deduplicated per endpoint,
    //    never stopping external sessions!
    assert_eq!(
        rep1.external_alerts.len(),
        1,
        "Fix 3: poll 1 must immediately alert on newly-seen external session: {rep1:?}"
    );
    assert_eq!(rep1.external_alerts[0].endpoint, "m-s-ext-pre");

    let ext_alert_cnt_1: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND priority = 'high' AND subject LIKE 'External/unmanaged Colab session detected:%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ext_alert_cnt_1, 1, "expected 1 immediate high-priority external session alert");

    // Poll 2 with the same external session -> deduplicated (0 new alerts)!
    let reap_out2 = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "--json", "colab", "reap"])
        .output()
        .unwrap();
    assert!(reap_out2.status.success());
    let rep2: colab::ColabPollReport = serde_json::from_slice(&reap_out2.stdout).unwrap();
    assert!(
        rep2.external_alerts.is_empty(),
        "Fix 3: same external endpoint must NOT spam every poll: {rep2:?}"
    );

    // Poll 3 after a SECOND new external session appears -> immediately alerts ONLY for the new one!
    write_state(serde_json::json!({
        "balance_cu": 479.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 22.40,
        "new_mode": "err_503",
        "sessions": {
            "m-s-ext-pre": { "name": "ext-nb-1", "hardware": "G4 (96 GB)" },
            "m-s-ext-new2": { "name": "ext-nb-2", "hardware": "T4 (16 GB)" }
        }
    }));
    let reap_out3 = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "--json", "colab", "reap"])
        .output()
        .unwrap();
    assert!(reap_out3.status.success());
    let rep3: colab::ColabPollReport = serde_json::from_slice(&reap_out3.stdout).unwrap();
    assert_eq!(rep3.external_alerts.len(), 1);
    assert_eq!(rep3.external_alerts[0].endpoint, "m-s-ext-new2");

    // External sessions were NEVER stopped (`stop` never called!) and overview reports both unmanaged
    let calls_raw = std::fs::read_to_string(mock_dir.join("calls.jsonl")).unwrap();
    assert!(
        !calls_raw.contains(r#""sub": "stop""#),
        "PeerSwarm must NEVER stop external sessions: {calls_raw}"
    );
    let ov = colab::build_colab_overview(&ws, &conn).unwrap();
    assert_eq!(ov.unmanaged_sessions_count, 2);
    assert_eq!(ov.unverified_teardown_count, 0);
}

#[test]
fn test_colab_review234_r2_i1_i2_i3_i4_and_nits() {
    use peerswarm::colab;

    let (_tmp, root) = setup_temp_repo();
    let scratch_home = root.join("scratch-home");
    std::fs::create_dir_all(&scratch_home).unwrap();
    let mock_dir = root.join("mock-colab-r234");
    let mock_bin = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();
    let mock_colab_path = mock_bin.join("colab");

    let cfg_path = root.join("peerswarm.toml");
    let mut cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    cfg_txt.push_str(&format!(
        r#"
[colab]
enabled = true
colab_bin = "{}"
default_gpu = "T4"
max_concurrent_jobs = 2
default_cu_cap = 10.0
default_max_run_secs = 60
provision_timeout_secs = 5
orphan_grace_secs = 120
monitor_poll_secs = 1
"#,
        mock_colab_path.display()
    ));
    std::fs::write(&cfg_path, cfg_txt).unwrap();

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    let bin = bin_path();

    std::fs::write(
        mock_bin.join("systemctl"),
        "#!/usr/bin/env bash\necho offline\nexit 1\n",
    )
    .unwrap();
    std::fs::write(
        mock_bin.join("systemd-run"),
        "#!/usr/bin/env bash\necho 'mock systemd-run unavailable' >&2\nexit 1\n",
    )
    .unwrap();

    let state_file = mock_dir.join("state.json");
    let calls_file = mock_dir.join("calls.jsonl");
    let write_state = |val: serde_json::Value| {
        std::fs::write(&state_file, serde_json::to_string_pretty(&val).unwrap()).unwrap();
    };

    let mock_colab = format!(
        r#"#!/usr/bin/env python3
import json, os, sys, time

STATE_PATH = {state_path}
LOG_PATH = {log_path}

def load_state():
    with open(STATE_PATH) as f:
        return json.load(f)

def save_state(st):
    with open(STATE_PATH + ".tmp", "w") as f:
        json.dump(st, f)
    os.replace(STATE_PATH + ".tmp", STATE_PATH)

args = sys.argv[1:]
cfg = None
rest = []
i = 0
while i < len(args):
    if args[i] == "--config" and i + 1 < len(args):
        cfg = args[i + 1]
        i += 2
    else:
        rest.append(args[i])
        i += 1

sub = rest[0] if rest else ""
with open(LOG_PATH, "a") as f:
    f.write(json.dumps({{"sub": sub, "args": rest, "cfg": cfg}}) + "\n")

st = load_state()

if sub == "usage":
    uc = int(st.get("usage_calls", 0)) + 1
    st["usage_calls"] = uc
    fail_after = st.get("fail_usage_after")
    if fail_after is not None and uc > int(fail_after):
        save_state(st)
        sys.stderr.write("usage endpoint timeout\n")
        sys.exit(1)
    bal = float(st.get("balance_cu", 500.0))
    drop = float(st.get("balance_drop_per_usage", 0.0))
    if drop > 0.0:
        st["balance_cu"] = max(0.0, bal - drop)
    save_state(st)
    rate = float(st.get("usage_rate_cu_hr", 0.0))
    n = len(st.get("sessions", []))
    print(f"Current balance: {{bal:.2f}} compute units")
    print(f"Usage rate: {{rate:.2f}}/hr")
    print(f"Active assignments: {{n}}")
    sys.exit(0)

if sub == "sessions":
    sc = int(st.get("sessions_calls", 0)) + 1
    st["sessions_calls"] = sc
    # Optional late-appearing session injected on a specific `sessions` call number (tests I4!)
    late = st.get("inject_session_on_call")
    if late and sc == int(late["call"]):
        st.setdefault("sessions", []).append(late["session"])
    save_state(st)
    sess = st.get("sessions", [])
    if not sess:
        print("[colab] No active sessions found on server.")
        sys.exit(0)
    for info in sess:
        ep = info.get("endpoint", "")
        hw = info.get("hardware", "T4")
        print(f"[{{info['name']}}] {{ep}} | Hardware: {{hw}} | Shape: STANDARD | Variant: GPU")
    sys.exit(0)

if sub == "new":
    mode = st.get("new_mode", "err_503")
    if mode == "err_503":
        sys.stderr.write("HTTPError: 503 Service Unavailable\n")
        sys.exit(1)
    elif mode == "leak_immediately":
        st.setdefault("sessions", []).append({{"name": "hex99a", "endpoint": "m-s-leak-i1", "hardware": "G4"}})
        save_state(st)
        sys.stderr.write("HTTPError: 503 Service Unavailable\n")
        sys.exit(1)
    elif mode == "timeout_late_start":
        time.sleep(10)
        sys.exit(1)
    sys.exit(1)

if sub == "stop":
    sys.stderr.write("unexpected stop called\n")
    sys.exit(1)

sys.exit(0)
"#,
        state_path = serde_json::to_string(state_file.to_str().unwrap()).unwrap(),
        log_path = serde_json::to_string(calls_file.to_str().unwrap()).unwrap(),
    );
    std::fs::write(mock_bin.join("colab"), mock_colab).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for f in ["colab", "systemctl", "systemd-run"] {
            std::fs::set_permissions(mock_bin.join(f), std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }
    }
    let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let mock_path = format!("{}:{sys_path}", mock_bin.display());

    let run_and_wait = |name: &str, prov_timeout: &str| -> i64 {
        let out = Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "--json",
                "job",
                "run",
                "--name",
                name,
                "--peer",
                "agy",
                "--lane",
                "colab",
                "--cu-cap",
                "10",
                "--provision-timeout",
                prov_timeout,
                "--",
                "true",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "job run {name} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let jid = serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()["id"]
            .as_i64()
            .unwrap();
        let _ = Command::new(&bin)
            .env("HOME", &scratch_home)
            .env("PATH", &mock_path)
            .args([
                "--root",
                root.to_str().unwrap(),
                "job",
                "wait",
                &jid.to_string(),
                "--timeout",
                "40",
            ])
            .output()
            .unwrap();
        jid
    };

    // === I1 (a): Leaked new session + balance drop MUST NOT be recorded as 0.0 CU, and reaping later must NOT zero it ===
    write_state(serde_json::json!({
        "balance_cu": 500.0,
        "balance_drop_per_usage": 2.5,
        "usage_rate_cu_hr": 11.2,
        "new_mode": "leak_immediately",
        "sessions": [
            { "name": "ext-pre", "endpoint": "m-s-ext-pre", "hardware": "G4" }
        ]
    }));
    let jid_i1a = run_and_wait("r234-i1-leak-drop", "5");
    let (st_i1a, ver_i1a, cu_i1a): (String, i64, Option<f64>) = conn
        .query_row(
            "SELECT state, teardown_verified, cu_spent FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![jid_i1a],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(st_i1a, "teardown_unverified");
    assert_eq!(ver_i1a, 0);
    assert!(
        cu_i1a.unwrap_or(0.0) >= 2.49,
        "I1: unverified teardown with balance drop MUST keep cautious balance delta (got {cu_i1a:?})"
    );
    let ov_i1a = colab::build_colab_overview(&ws, &conn).unwrap();
    assert!(ov_i1a.total_cu_spent_24h >= 2.49);
    assert!(ov_i1a.unverified_spend_jobs_24h >= 1);
    assert!(ov_i1a.active_jobs.iter().any(|j| j.job_id == jid_i1a && j.cu_spent_unverified));

    // Supervisor must have alerted BOTH master (alert) AND operator (visible master chat, NOT decision card)!
    let op_chat_i1a: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE from_peer = 'agy' AND to_peer = 'operator' AND kind = 'chat' AND subject LIKE ?1",
            rusqlite::params![format!("[Colab Watchdog — automated] Colab teardown NOT verified for job #{jid_i1a} %")],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(op_chat_i1a, 1, "I2+R241-I1: unverified teardown must send visible --kind chat to operator");
    let ask_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM operator_asks", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ask_cnt, 0, "I2: Colab alerts must NOT create operator decision cards");

    // Reconcile once the leaked session is manually removed -> two clean polls required (R241 I2) and cu_spent MUST NOT be zeroed!
    write_state(serde_json::json!({
        "balance_cu": 495.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "new_mode": "err_503",
        "sessions": [
            { "name": "ext-pre", "endpoint": "m-s-ext-pre", "hardware": "G4" }
        ]
    }));
    let rep_reconcile_1 = colab::poll_and_reap_once_with_recheck_delay(&ws, &conn, false, false, 0).unwrap();
    assert!(!rep_reconcile_1.reconciled_absent_jobs.contains(&jid_i1a));
    let rep_reconcile = colab::poll_and_reap_once_with_recheck_delay(&ws, &conn, false, false, 0).unwrap();
    assert!(rep_reconcile.reconciled_absent_jobs.contains(&jid_i1a));
    let cu_i1a_after: Option<f64> = conn
        .query_row(
            "SELECT cu_spent FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![jid_i1a],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        cu_i1a_after, cu_i1a,
        "I1: reconciling later must NOT zero cu_spent without proof"
    );

    // === I1 (b): Unverified teardown with NO usable final usage reading records NULL (unknown), NEVER 0.0 ===
    write_state(serde_json::json!({
        "balance_cu": 495.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "fail_usage_after": 1,
        "new_mode": "leak_immediately",
        "sessions": [
            { "name": "ext-pre", "endpoint": "m-s-ext-pre", "hardware": "G4" }
        ]
    }));
    let jid_i1b = run_and_wait("r234-i1-unknown-cu", "5");
    let (st_i1b, cu_i1b): (String, Option<f64>) = conn
        .query_row(
            "SELECT state, cu_spent FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![jid_i1b],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(st_i1b, "teardown_unverified");
    assert_eq!(cu_i1b, None, "I1: missing balance reading on unverified teardown must be None/unknown, NEVER 0.0");
    let ov_i1b = colab::build_colab_overview(&ws, &conn).unwrap();
    assert!(ov_i1b.unknown_spend_jobs_24h >= 1);
    assert!(ov_i1b.unknown_spend_jobs_30d >= 1);
    let status_out = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "colab", "status"])
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_txt = String::from_utf8_lossy(&status_out.stdout);
    assert!(
        status_txt.contains("cu=unknown/") && status_txt.contains("unknown"),
        "I1: colab status must show unknown spend clearly: {status_txt}"
    );
    // Clear jid_i1b to free slot for subsequent checks
    conn.execute(
        "UPDATE colab_jobs SET state = 'orphaned', teardown_verified = 1 WHERE job_id = ?1",
        rusqlite::params![jid_i1b],
    )
    .unwrap();

    // === I4: Late-starting session appearing BETWEEN check 1 and check 2 fails closed into teardown_unverified ===
    // Call 1 = pre-provision snapshot (only ext-pre); Call 2 = check 1 (only ext-pre); Call 3 = check 2 (late session appears!).
    write_state(serde_json::json!({
        "balance_cu": 495.0,
        "balance_drop_per_usage": 1.0,
        "usage_rate_cu_hr": 11.2,
        "new_mode": "timeout_late_start",
        "sessions": [
            { "name": "ext-pre", "endpoint": "m-s-ext-pre", "hardware": "G4" }
        ],
        "inject_session_on_call": {
            "call": 3,
            "session": { "name": "late-hex9", "endpoint": "m-s-late-between", "hardware": "T4" }
        }
    }));
    let jid_i4_late = run_and_wait("r234-i4-late-session", "1");
    let (st_late, ver_late, cu_late): (String, i64, Option<f64>) = conn
        .query_row(
            "SELECT state, teardown_verified, cu_spent FROM colab_jobs WHERE job_id = ?1",
            rusqlite::params![jid_i4_late],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(st_late, "teardown_unverified", "I4: session appearing between check 1 and check 2 MUST fail closed!");
    assert_eq!(ver_late, 0);
    assert!(cu_late.unwrap_or(0.0) >= 0.99, "I1+I4: late-leaked unverified job must keep balance delta");
    let late_msg_body: String = conn
        .query_row(
            "SELECT body FROM messages WHERE from_peer = 'agy' AND to_peer = 'operator' AND kind = 'chat' AND subject LIKE ?1 LIMIT 1",
            rusqlite::params![format!("[Colab Watchdog — automated] Colab teardown NOT verified for job #{jid_i4_late} %")],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        late_msg_body.contains("appeared late between check 1 and check 2")
            && late_msg_body.contains("might be ours"),
        "I4: alert body must report late appearance & might-be-ours caveat: {late_msg_body}"
    );
    conn.execute(
        "UPDATE colab_jobs SET state = 'orphaned', teardown_verified = 1 WHERE job_id = ?1",
        rusqlite::params![jid_i4_late],
    )
    .unwrap();

    // === I4 + NIT 1: 503 rejection still performs BOTH absence checks and records the delay caveat ===
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "new_mode": "err_503",
        "sessions": [
            { "name": "ext-pre", "endpoint": "m-s-ext-pre", "hardware": "G4" }
        ]
    }));
    let jid_i4_503 = run_and_wait("r234-i4-503-two-checks", "5");
    let st_after_503: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&state_file).unwrap()).unwrap();
    assert_eq!(
        st_after_503["sessions_calls"].as_i64(),
        Some(3),
        "I4+NIT1: 503 must run pre-snapshot (1) + check 1 (2) + check 2 (3) = 3 `colab sessions` calls!"
    );
    let ev_details: String = conn
        .query_row(
            "SELECT details_json FROM events WHERE kind = 'colab.job_ended' AND summary LIKE ?1 ORDER BY id DESC LIMIT 1",
            rusqlite::params![format!("Colab job #{jid_i4_503} %")],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        ev_details.contains("lowers late-start risk")
            && ev_details.contains("does not prove no session can start later"),
        "I4: result must record risk caveat: {ev_details}"
    );

    // === I3: `colab reap --force` MUST leave teardown_unverified unverified when no saved list exists & unexplained hex session remains ===
    let legacy_cfg = ws.work_dir.join("colab/job-99999/sessions.json");
    std::fs::create_dir_all(legacy_cfg.parent().unwrap()).unwrap();
    let now_ts = chrono::Utc::now().to_rfc3339();
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file, status, started_at, last_checked_at)
         VALUES (99999, 'legacy-no-pre', 'unit-legacy-99999', 'colab', 'agy', '/tmp', 'true', '/tmp/l.log', '/tmp/l.exit', 'failed', ?1, ?1)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, teardown_verified)
         VALUES (99999, 'ps-j99999-legacy', NULL, ?1, 'T4', 0, 5.0, 60, 'teardown_unverified', ?2, 0)",
        rusqlite::params![legacy_cfg.to_string_lossy().to_string(), now_ts],
    )
    .unwrap();
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "a1b2c3d4", "endpoint": "m-s-plain-hex", "hardware": "G4" }
        ]
    }));
    let rep_force = colab::poll_and_reap_once(&ws, &conn, false, true).unwrap();
    assert!(
        !rep_force.reconciled_absent_jobs.contains(&99999),
        "I3: --force MUST NOT clear teardown_unverified when an unexplained plain-hex session remains without pre_endpoints.json"
    );
    let (st_99999, ver_99999): (String, i64) = conn
        .query_row(
            "SELECT state, teardown_verified FROM colab_jobs WHERE job_id = 99999",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(st_99999, "teardown_unverified");
    assert_eq!(ver_99999, 0);
    // And since recent endpointless 503 job exists, the external alert for `a1b2c3d4` must warn it might be ours!
    let ext_op_body: String = conn
        .query_row(
            "SELECT body FROM messages WHERE from_peer = 'agy' AND to_peer = 'operator' AND kind = 'chat' AND subject LIKE '[Colab Watchdog — automated] External/unmanaged Colab session detected:%a1b2c3d4%' LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        ext_op_body.contains("might be ours"),
        "I4: new unknown session alert after recent 503/timeout must say it might be ours: {ext_op_body}"
    );

    // === I2: Failed first send -> retry succeeds -> zero repeats afterward (tested via real SQLite trigger!) ===
    conn.execute_batch(
        "CREATE TEMP TRIGGER fail_op_once
         BEFORE INSERT ON messages
         WHEN NEW.to_peer = 'operator'
         BEGIN
             SELECT RAISE(ABORT, 'simulated operator mail send failure');
         END;",
    )
    .unwrap();
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "a1b2c3d4", "endpoint": "m-s-plain-hex", "hardware": "G4" },
            { "name": "retry-ext", "endpoint": "m-s-retry-ext", "hardware": "T4" },
            { "name": "?", "endpoint": "m-s-retry-q", "hardware": "T4" }
        ]
    }));
    // Poll 1: master alerts succeed & are recorded; operator chat sends FAIL & are NOT recorded!
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    let master_retry_1: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND (subject LIKE '%m-s-retry-ext%' OR subject LIKE '%m-s-retry-q%')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let op_retry_1: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'operator' AND kind = 'chat' AND (subject LIKE '%m-s-retry-ext%' OR subject LIKE '%m-s-retry-q%')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(master_retry_1, 2, "I2: master alerts must succeed independently");
    assert_eq!(op_retry_1, 0, "I2: simulated operator send failure must yield 0 operator messages");

    // Drop the failure trigger -> Poll 2 retries ONLY operator (master MUST NOT repeat!)
    conn.execute_batch("DROP TRIGGER fail_op_once;").unwrap();
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    let master_retry_2: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'agy' AND kind = 'alert' AND (subject LIKE '%m-s-retry-ext%' OR subject LIKE '%m-s-retry-q%')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let op_retry_2: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'operator' AND kind = 'chat' AND (subject LIKE '%m-s-retry-ext%' OR subject LIKE '%m-s-retry-q%')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(master_retry_2, 2, "I2: master must NOT repeat on retry poll");
    assert_eq!(op_retry_2, 2, "I2: operator chat must retry and succeed for BOTH external and [?] unproven sessions");

    // Poll 3: NEITHER master NOR operator repeats!
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    let op_retry_3: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE to_peer = 'operator' AND kind = 'chat' AND (subject LIKE '%m-s-retry-ext%' OR subject LIKE '%m-s-retry-q%')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(op_retry_3, 2, "I2: no repeats after retry succeeds");

    // === NIT 2: Indistinguishable unidentifiable sessions alert again when count rises 1 -> 2 ===
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "noep-nb", "endpoint": "?", "hardware": "T4" }
        ]
    }));
    let rep_noep1 = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(rep_noep1.external_alerts.len(), 1);
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "balance_drop_per_usage": 0.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "noep-nb", "endpoint": "?", "hardware": "T4" },
            { "name": "noep-nb", "endpoint": "?", "hardware": "T4" }
        ]
    }));
    let rep_noep2 = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(
        rep_noep2.external_alerts.len(),
        1,
        "NIT 2: rising count of indistinguishable unidentifiable sessions must re-alert"
    );

    // === NIT 3 + R241 NIT 2: Running job spend in `colab status` is labeled `(account estimate, still running)` ===
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file, status, started_at, last_checked_at)
         VALUES (99998, 'running-est', 'unit-run-99998', 'colab', 'agy', '/tmp', 'true', '/tmp/r.log', '/tmp/r.exit', 'running', ?1, ?1)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, cu_spent, state, created_at, teardown_verified)
         VALUES (99998, 'ps-j99998-run', 'm-s-run-est', '/tmp/r.json', 'G4', 0, 10.0, 60, 1.25, 'running', ?1, 0)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    let status_run = Command::new(&bin)
        .env("HOME", &scratch_home)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "colab", "status"])
        .output()
        .unwrap();
    assert!(status_run.status.success());
    let status_run_txt = String::from_utf8_lossy(&status_run.stdout);
    assert!(
        status_run_txt.contains("(account estimate, still running)"),
        "NIT 3 + R241 NIT 2: running job spend must be labeled as an account estimate while still running: {status_run_txt}"
    );
}

#[test]
fn test_colab_review241_r3_dashboard_visibility_push_two_poll_reconcile_and_min_delay() {
    use peerswarm::{colab, db, operator, push};
    use std::sync::{Arc, Mutex};

    // === NIT 1: Production config MUST reject `absent_recheck_delay_secs < 15` ===
    {
        let (_tmp_bad, bad_root) = setup_temp_repo();
        let bad_cfg = bad_root.join("peerswarm.toml");
        let mut txt = std::fs::read_to_string(&bad_cfg).unwrap();
        txt.push_str("\n[colab]\nenabled = true\nabsent_recheck_delay_secs = 0\n");
        std::fs::write(&bad_cfg, txt).unwrap();
        let err = Workspace::discover(Some(&bad_root)).unwrap_err();
        assert!(
            err.to_string().contains("at least 15 seconds"),
            "NIT 1: absent_recheck_delay_secs=0 must be rejected by config validation, got: {err:#}"
        );
    }

    let (_tmp, root) = setup_temp_repo();
    let mock_dir = root.join("mock-colab-r241");
    let mock_bin = mock_dir.join("bin");
    std::fs::create_dir_all(&mock_bin).unwrap();
    let mock_colab_path = mock_bin.join("colab");
    let state_file = mock_dir.join("state.json");
    let write_state = |val: serde_json::Value| {
        std::fs::write(&state_file, serde_json::to_string_pretty(&val).unwrap()).unwrap();
    };

    let cfg_path = root.join("peerswarm.toml");
    let mut cfg_txt = std::fs::read_to_string(&cfg_path).unwrap();
    cfg_txt.push_str(&format!(
        r#"
[colab]
enabled = true
colab_bin = "{}"
default_gpu = "T4"
max_concurrent_jobs = 1
default_cu_cap = 5.0
default_max_run_secs = 60
provision_timeout_secs = 5
orphan_grace_secs = 120
monitor_poll_secs = 1
"#,
        mock_colab_path.display()
    ));
    std::fs::write(&cfg_path, cfg_txt).unwrap();

    let mock_colab = format!(
        r#"#!/usr/bin/env python3
import json, sys

STATE_PATH = {state_path}
with open(STATE_PATH) as f:
    st = json.load(f)

args = sys.argv[1:]
rest = []
i = 0
while i < len(args):
    if args[i] == "--config" and i + 1 < len(args):
        i += 2
    else:
        rest.append(args[i])
        i += 1
sub = rest[0] if rest else ""

if sub == "usage":
    bal = float(st.get("balance_cu", 500.0))
    rate = float(st.get("usage_rate_cu_hr", 0.0))
    n = len(st.get("sessions", []))
    print(f"Current balance: {{bal:.2f}} compute units")
    print(f"Usage rate: {{rate:.2f}}/hr")
    print(f"Active assignments: {{n}}")
    sys.exit(0)

if sub == "sessions":
    if st.get("fail_sessions", False):
        sys.stderr.write("simulated sessions query failure\n")
        sys.exit(1)
    sess = st.get("sessions", [])
    if not sess:
        print("[colab] No active sessions found on server.")
        sys.exit(0)
    for info in sess:
        print(f"[{{info['name']}}] {{info['endpoint']}} | Hardware: {{info.get('hardware','T4')}} | Shape: STANDARD | Variant: GPU")
    sys.exit(0)

sys.exit(0)
"#,
        state_path = serde_json::to_string(state_file.to_str().unwrap()).unwrap(),
    );
    std::fs::write(&mock_colab_path, mock_colab).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&mock_colab_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let conn = open_workspace_db(&ws).unwrap();

    // === I1: Dashboard chat visibility (`load_operator_chat_overview` + `load_chat_history`) + fake push sender ===
    let captured_pushes: Arc<Mutex<Vec<push::CapturedPush>>> = Arc::new(Mutex::new(Vec::new()));
    let fail_push = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cap_clone = Arc::clone(&captured_pushes);
    let fail_clone = Arc::clone(&fail_push);
    let root_clone = ws.repo_root.clone();
    let _push_guard = push::install_test_push_hook(move |p| {
        if p.repo_root != root_clone {
            return Ok(());
        }
        cap_clone.lock().unwrap().push(p);
        if fail_clone.load(std::sync::atomic::Ordering::SeqCst) {
            anyhow::bail!("simulated 502 push gateway failure");
        }
        Ok(())
    });

    // Seed an unverified teardown job (#77001) PLUS an older invisible `op-watchdog` chat row to prove
    // the poll does NOT treat an invisible `from_peer='watchdog'` row as delivered to TJ!
    let now_ts = chrono::Utc::now().to_rfc3339();
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file, status, started_at, last_checked_at)
         VALUES (77001, 'unver-vis', 'unit-77001', 'colab', 'agy', '/tmp', 'true', '/tmp/u.log', '/tmp/u.exit', 'failed', ?1, ?1)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, teardown_verified)
         VALUES (77001, 'ps-j77001-unver', NULL, '/tmp/nonexistent-77001/sessions.json', 'T4', 0, 5.0, 60, 'teardown_unverified', ?1, 0)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO messages (thread_id, from_peer, to_peer, kind, priority, subject, body, created_at)
         VALUES ('op-watchdog', 'watchdog', 'operator', 'chat', 'high', 'Colab teardown NOT verified for job #77001 (ps-j77001-unver)', 'old invisible row', ?1)",
        rusqlite::params![now_ts],
    )
    .unwrap();

    // Poll with 1 plain external session + 1 `[?]` unproven session + 1 unverified teardown job (#77001)
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "ext-human", "endpoint": "m-s-ext-vis", "hardware": "G4" },
            { "name": "?", "endpoint": "m-s-unproven-vis", "hardware": "T4" }
        ]
    }));
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();

    // Verify through the EXACT dashboard path: `load_operator_chat_overview` + `load_chat_history`!
    let chat_ov = operator::load_operator_chat_overview(&ws, &conn).unwrap();
    let agy_thread = chat_ov
        .threads
        .get("agy")
        .expect("master peer 'agy' thread must exist in operator chat overview");
    assert_eq!(agy_thread.thread_id, "op-agy");
    assert_eq!(
        agy_thread.unread, 3,
        "I1: TJ must see all 3 alerts (external, [?] unproven, unverified teardown #77001) as unread in agy's chat thread: {agy_thread:?}"
    );
    assert_eq!(chat_ov.unread_total, 3);
    assert!(
        agy_thread
            .last_preview
            .as_deref()
            .unwrap_or("")
            .contains("Colab Watchdog"),
        "I1: preview must clearly label automated Colab Watchdog: {:?}",
        agy_thread.last_preview
    );

    let hist = operator::load_chat_history(&ws, &conn, "agy", 50, None).unwrap();
    assert_eq!(hist.messages.len(), 3);
    for msg in &hist.messages {
        assert!(msg.subject.starts_with("[Colab Watchdog — automated]"));
        assert!(msg.body.contains("[Automated alert from PeerSwarm Colab Watchdog"));
    }
    let ask_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM operator_asks", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ask_cnt, 0, "I1: must NEVER create decision cards");

    // Fake push sender captured EXACTLY 3 pushes, all deep-linked to `/#chat/agy` with automated Watchdog title!
    {
        let pushes = captured_pushes.lock().unwrap();
        assert_eq!(pushes.len(), 3, "I1: expected 1 push per due alert, got: {pushes:?}");
        for p in pushes.iter() {
            assert_eq!(p.url, "/#chat/agy", "I1: push link must target TJ's visible agy chat thread");
            assert_eq!(p.title, "Colab Watchdog (automated)", "I1: push title must NOT say 'agy replied'");
            assert!(p.ask_id.is_none());
        }
    }

    // Subsequent poll with unchanged state -> ZERO new pushes and ZERO duplicate chat rows!
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(captured_pushes.lock().unwrap().len(), 3);
    assert_eq!(operator::load_operator_chat_overview(&ws, &conn).unwrap().unread_total, 3);

    // Unproven session cooldown elapsed -> fires 1 more push + 1 more visible chat row for `[?]` only!
    let old_cd = (chrono::Utc::now() - chrono::Duration::seconds(2400)).to_rfc3339();
    conn.execute(
        "UPDATE colab_orphan_seen SET reaped_at = ?1 WHERE session_key LIKE 'op:unproven:%'",
        rusqlite::params![old_cd],
    )
    .unwrap();
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(captured_pushes.lock().unwrap().len(), 4, "I1: unproven session must push again after cooldown");
    assert_eq!(operator::load_operator_chat_overview(&ws, &conn).unwrap().unread_total, 4);

    // Simulated Web Push failure -> DB chat row MUST stay saved & visible, push error logged, no duplicate spam next poll!
    fail_push.store(true, std::sync::atomic::Ordering::SeqCst);
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "ext-human", "endpoint": "m-s-ext-vis", "hardware": "G4" },
            { "name": "?", "endpoint": "m-s-unproven-vis", "hardware": "T4" },
            { "name": "ext-push-fail", "endpoint": "m-s-ext-pf", "hardware": "T4" }
        ]
    }));
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(captured_pushes.lock().unwrap().len(), 5);
    assert_eq!(
        operator::load_operator_chat_overview(&ws, &conn).unwrap().unread_total,
        5,
        "I1: saved chat message must remain visible even when push fails"
    );
    let log_txt = std::fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
    assert!(log_txt.contains("simulated 502 push gateway failure"));
    // Next poll does NOT spam a duplicate DB chat row after push failure
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert_eq!(operator::load_operator_chat_overview(&ws, &conn).unwrap().unread_total, 5);
    fail_push.store(false, std::sync::atomic::Ordering::SeqCst);

    // Mark #77001 verified to clear it before I2 tests
    conn.execute("UPDATE colab_jobs SET state='orphaned', teardown_verified=1 WHERE job_id=77001", []).unwrap();

    // === I2: Two-check non-sleeping confirmation in `poll_and_reap_once` ===
    // 1. Supervisor dies during `colab new`: dead PID (99999999), state='provisioning', endpoint=NULL, teardown_verified=0.
    let job77_cfg = ws.work_dir.join("colab/job-77002/sessions.json");
    std::fs::create_dir_all(job77_cfg.parent().unwrap()).unwrap();
    let pre_eps: std::collections::HashSet<String> = ["m-s-pre-only".to_string()].into_iter().collect();
    colab::save_pre_endpoints(&job77_cfg, &pre_eps).unwrap();
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file, status, pid, pid_start_ticks, started_at, last_checked_at)
         VALUES (77002, 'died-during-new', 'unit-77002', 'colab', 'agy', '/tmp', 'true', '/tmp/d.log', '/tmp/d.exit', 'running', 99999999, 1, ?1, ?1)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, teardown_verified)
         VALUES (77002, 'ps-j77002-died', NULL, ?1, 'T4', 0, 5.0, 60, 'provisioning', ?2, 0)",
        rusqlite::params![job77_cfg.to_string_lossy().to_string(), now_ts],
    )
    .unwrap();

    // 2. First clean poll (empty session list AND even with `force_reap = true`!):
    //    MUST NOT mark teardown_verified=1, MUST keep concurrency slot held, MUST persist check1 timestamp!
    write_state(serde_json::json!({ "balance_cu": 490.0, "usage_rate_cu_hr": 0.0, "sessions": [] }));
    let rep_c1 = colab::poll_and_reap_once(&ws, &conn, false, true).unwrap();
    assert!(!rep_c1.reconciled_absent_jobs.contains(&77002), "I2: single clean poll (even empty + --force) must NOT verify");
    let tv_c1: i64 = conn.query_row("SELECT teardown_verified FROM colab_jobs WHERE job_id = 77002", [], |r| r.get(0)).unwrap();
    assert_eq!(tv_c1, 0);
    assert!(
        db::get_meta(&conn, "colab_absent_check1:77002").is_some(),
        "I2: first clean check timestamp must be persisted in schema_meta"
    );
    // Concurrency slot (`max_concurrent_jobs = 1`) must still be held!
    let blocked_out = Command::new(bin_path())
        .args(["--root", root.to_str().unwrap(), "job", "run", "--name", "slot-blocked", "--peer", "agy", "--lane", "colab", "--", "true"])
        .output()
        .unwrap();
    assert!(!blocked_out.status.success(), "I2: slot must stay held after only 1 clean check");
    assert!(
        String::from_utf8_lossy(&blocked_out.stderr).contains("concurrency cap reached"),
        "expected concurrency cap error, got: {}",
        String::from_utf8_lossy(&blocked_out.stderr)
    );

    // 3. Session appearing between two polls resets check-1 state and catches it!
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "usage_rate_cu_hr": 11.2,
        "sessions": [
            { "name": "late-appear", "endpoint": "m-s-late-between-polls", "hardware": "T4" }
        ]
    }));
    let rep_late = colab::poll_and_reap_once(&ws, &conn, false, true).unwrap();
    assert!(!rep_late.reconciled_absent_jobs.contains(&77002));
    assert!(
        db::get_meta(&conn, "colab_absent_check1:77002").is_none(),
        "I2: unexplained session appearing between polls MUST reset saved check-1 timestamp"
    );

    // 4. Failed second check resets check-1 state!
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "usage_rate_cu_hr": 0.0,
        "sessions": [
            { "name": "pre-only", "endpoint": "m-s-pre-only", "hardware": "G4" }
        ]
    }));
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert!(db::get_meta(&conn, "colab_absent_check1:77002").is_some());
    write_state(serde_json::json!({ "balance_cu": 490.0, "fail_sessions": true, "sessions": [] }));
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert!(
        db::get_meta(&conn, "colab_absent_check1:77002").is_none(),
        "I2: failed second check MUST reset saved check-1 timestamp"
    );

    // 5. Restart between check 1 and check 2 preserves timestamp & confirms only after >= 15s delay!
    write_state(serde_json::json!({
        "balance_cu": 490.0,
        "usage_rate_cu_hr": 0.0,
        "sessions": [
            { "name": "pre-only", "endpoint": "m-s-pre-only", "hardware": "G4" }
        ]
    }));
    let _ = colab::poll_and_reap_once(&ws, &conn, false, false).unwrap();
    assert!(db::get_meta(&conn, "colab_absent_check1:77002").is_some());
    // Simulate fresh process restart (new Workspace + new DB connection)
    drop(conn);
    let ws2 = Workspace::discover(Some(&root)).unwrap();
    let conn2 = open_workspace_db(&ws2).unwrap();
    // Immediate poll before 15s elapsed -> still unverified!
    let rep_early = colab::poll_and_reap_once(&ws2, &conn2, false, true).unwrap();
    assert!(!rep_early.reconciled_absent_jobs.contains(&77002), "I2: must wait >= 15s even with --force");
    assert!(db::get_meta(&conn2, "colab_absent_check1:77002").is_some());
    // Backdate saved check-1 timestamp by 20s -> next poll confirms & frees slot!
    let backdated = (chrono::Utc::now() - chrono::Duration::seconds(20)).to_rfc3339();
    db::set_meta(&conn2, "colab_absent_check1:77002", &backdated).unwrap();
    let rep_done = colab::poll_and_reap_once(&ws2, &conn2, false, false).unwrap();
    assert!(rep_done.reconciled_absent_jobs.contains(&77002), "I2: 2nd clean poll after delay must confirm");
    let tv_final: i64 = conn2.query_row("SELECT teardown_verified FROM colab_jobs WHERE job_id = 77002", [], |r| r.get(0)).unwrap();
    assert_eq!(tv_final, 1);
    assert!(db::get_meta(&conn2, "colab_absent_check1:77002").is_none());

    // === NIT 1 helper + NIT 2 running vs finished unverified separation ===
    let (v_fast, note_fast) = colab::verify_absent_without_endpoint_with_delay(
        &ws2,
        &conn2,
        &job77_cfg,
        "ps-j77002-died",
        Some(&pre_eps),
        Duration::from_millis(20),
    );
    assert!(v_fast);
    assert!(note_fast.unwrap_or_default().contains("lowers late-start risk"));

    // Running job must NOT inflate unverified_spend_jobs_24h or unknown_spend_jobs_24h!
    conn2.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file, status, started_at, last_checked_at)
         VALUES (77003, 'still-running', 'unit-77003', 'colab', 'agy', '/tmp', 'true', '/tmp/r3.log', '/tmp/r3.exit', 'running', ?1, ?1)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    conn2.execute(
        "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, cu_spent, state, created_at, teardown_verified)
         VALUES (77003, 'ps-j77003-run', 'm-s-live-r3', '/tmp/r3.json', 'G4', 0, 5.0, 60, 0.75, 'running', ?1, 0)",
        rusqlite::params![now_ts],
    )
    .unwrap();
    let ov_nit2 = colab::build_colab_overview(&ws2, &conn2).unwrap();
    let run_view = ov_nit2.active_jobs.iter().find(|j| j.job_id == 77003).unwrap();
    assert!(run_view.cu_spent_is_running_estimate, "NIT 2: running job must be flagged as running estimate");
    assert!(!run_view.cu_spent_unverified, "NIT 2: running job must NOT be flagged as cu_spent_unverified");
    assert_eq!(ov_nit2.unverified_spend_jobs_24h, 0, "NIT 2: running job must NOT count in unverified_spend_jobs_24h");
    assert_eq!(ov_nit2.running_estimate_jobs_24h, 1, "NIT 2: running job must count in running_estimate_jobs_24h");
}

#[test]
fn test_ocr_code_review_routing_fallback_vendor_cooldown_and_ui_toggle() {
    use peerswarm::{ocr, push, review, server};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let (_tmp, root) = setup_temp_repo();

    // Create a real feature branch with a code diff so resolve_git_review_target resolves cleanly.
    assert!(Command::new("git")
        .args(["checkout", "-b", "work/codex/ocr-demo"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/demo.rs"), "pub fn add(a: i32, b: i32) -> i32 { a + b }\n").unwrap();
    assert!(Command::new("git")
        .args(["add", "src/demo.rs"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .env("GIT_AUTHOR_NAME", "PeerSwarm Test")
        .env("GIT_AUTHOR_EMAIL", "test@peerswarm.local")
        .env("GIT_COMMITTER_NAME", "PeerSwarm Test")
        .env("GIT_COMMITTER_EMAIL", "test@peerswarm.local")
        .args(["commit", "-m", "add demo helper"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());
    let sha_out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(&root)
        .output()
        .unwrap();
    let head_sha = String::from_utf8_lossy(&sha_out.stdout).trim().to_string();
    assert!(Command::new("git")
        .args(["checkout", "dev"])
        .current_dir(&root)
        .status()
        .unwrap()
        .success());

    // Fake API key file inside the isolated temp root (must never leak to config.json, DB, or artifacts!)
    let secret_key = "sk-or-v1-test-ocr-secret-999988887777";
    let key_file = root.join("ocr-test.apikey");
    std::fs::write(&key_file, format!("{secret_key}\n")).unwrap();
    let _ = std::fs::set_permissions(&key_file, std::fs::Permissions::from_mode(0o600));

    // Mock OCR binary controlled via mode file; also asserts hermetic OCR_HOME/config.json has NO secret!
    let mode_file = root.join("mock-ocr-mode.txt");
    let seen_models_log = root.join("mock-ocr-models.log");
    let mock_ocr = root.join("mock-ocr");
    let script = format!(
        r#"#!/usr/bin/env bash
set -euo pipefail
OUT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --output) OUT="$2"; shift 2 ;;
    *) shift ;;
  esac
done

# Hermetic secret check: config.json on disk must NEVER contain the API key; env must carry OPENROUTER_API_KEY
if [[ -z "${{OCR_HOME:-}}" || ! -f "$OCR_HOME/config.json" ]]; then
  echo "missing OCR_HOME/config.json" >&2
  exit 2
fi
if grep -q "{secret_key}" "$OCR_HOME/config.json"; then
  echo "LEAKED_API_KEY_IN_CONFIG_JSON" >&2
  exit 3
fi
if [[ "${{OPENROUTER_API_KEY:-}}" != "{secret_key}" ]]; then
  echo "MISSING_OPENROUTER_API_KEY_ENV" >&2
  exit 4
fi

MODEL=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("model",""))' "$OCR_HOME/config.json")
echo "$MODEL" >> "{seen_log}"
MODE=$(cat "{mode_file}" 2>/dev/null || echo "findings")

case "$MODE" in
  findings)
    cat > "$OUT" <<'JSON'
{{
  "status": "complete",
  "message": "Found issues",
  "analysis": "Checked src/demo.rs arithmetic bounds.",
  "summary": {{ "files_reviewed": 2, "comments": 3, "total_tokens": 42000, "input_tokens": 38000, "output_tokens": 4000, "cache_read_tokens": 20000, "elapsed": "3.2s" }},
  "manifest": {{ "terminal_state": "complete", "coverage": {{ "failed": [] }} }},
  "comments": [
    {{ "path": "src/demo.rs", "start_line": 1, "end_line": 1, "severity": "critical", "category": "bug", "content": "Unchecked overflow on i32::MAX", "suggestion_code": "a.checked_add(b)" }},
    {{ "path": "src/demo.rs", "start_line": 1, "end_line": 1, "severity": "high", "category": "bug", "content": "Missing unit test for negative inputs" }},
    {{ "path": "src/demo.rs", "start_line": 1, "end_line": 1, "severity": "low", "category": "style", "content": "Add doc comment" }}
  ]
}}
JSON
    exit 0
    ;;
  clean)
    cat > "$OUT" <<'JSON'
{{
  "status": "complete",
  "message": "No comments generated.",
  "summary": {{ "files_reviewed": 2, "comments": 0, "total_tokens": 18000, "input_tokens": 16000, "output_tokens": 2000, "cache_read_tokens": 10000, "elapsed": "1.8s" }},
  "manifest": {{ "terminal_state": "complete", "coverage": {{ "failed": [] }} }},
  "comments": []
}}
JSON
    exit 0
    ;;
  partial_fail)
    cat > "$OUT" <<'JSON'
{{
  "status": "partial",
  "message": "One subtask failed",
  "summary": {{ "files_reviewed": 1, "comments": 0, "total_tokens": 5000 }},
  "manifest": {{
    "terminal_state": "partial",
    "failure_class": "provider",
    "coverage": {{ "failed": [{{ "classification": "provider", "summary": "upstream timeout" }}] }}
  }},
  "comments": []
}}
JSON
    exit 0
    ;;
  vendor_402)
    echo "Error: HTTP 402 Payment Required: insufficient credits for key {secret_key}" >&2
    exit 1
    ;;
  *)
    echo "unknown mock mode: $MODE" >&2
    exit 1
    ;;
esac
"#,
        secret_key = secret_key,
        seen_log = seen_models_log.display(),
        mode_file = mode_file.display(),
    );
    std::fs::write(&mock_ocr, script).unwrap();
    std::fs::set_permissions(&mock_ocr, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Append [ocr] configuration to peerswarm.toml
    let ocr_toml = format!(
        r#"
[ocr]
enabled = true
binary = "{bin}"
api_base = "https://openrouter.ai/api/v1"
protocol = "openai"
api_key_env = ""
api_key_file = "{key}"
default_effort = "medium"
max_concurrent = 2
subtask_concurrency = 2
timeout_mins = 5
billing_cooldown_secs = 1800
transient_cooldown_secs = 300

[ocr.vendors.google]
fast = {{ model = "google/gemini-4-neon", reasoning_effort = "medium", ocr_effort = "low" }}
standard = {{ model = "google/gemini-4-neon", reasoning_effort = "high", ocr_effort = "medium" }}
premium = {{ model = "google/gemini-4-neon", reasoning_effort = "xhigh", ocr_effort = "high" }}

[ocr.vendors.anthropic]
fast = {{ model = "anthropic/claude-sonnet-5.5", reasoning_effort = "medium", ocr_effort = "low" }}
standard = {{ model = "anthropic/claude-opus-5.5", reasoning_effort = "high", ocr_effort = "medium" }}
premium = {{ model = "anthropic/claude-fable-5.2", reasoning_effort = "high", ocr_effort = "high" }}

[ocr.vendors.openai]
fast = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "medium", ocr_effort = "low" }}
standard = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "high", ocr_effort = "medium" }}
premium = {{ model = "openai/gpt-6.2-astra", reasoning_effort = "high", ocr_effort = "high" }}
"#,
        bin = mock_ocr.display(),
        key = key_file.display(),
    );
    let mut cfg_txt = std::fs::read_to_string(root.join("peerswarm.toml")).unwrap();
    cfg_txt.push_str(&ocr_toml);
    std::fs::write(root.join("peerswarm.toml"), cfg_txt).unwrap();

    let ws = Workspace::load_from_root(root.clone()).unwrap();
    let conn = open_workspace_db(&ws).unwrap();
    // Simulate active background worker heartbeat (as `peerswarm serve` maintains)
    ocr::record_worker_heartbeat(&conn);

    let mg = merge::enqueue_merge_with_review(
        &conn,
        None,
        "work/codex/ocr-demo",
        "dev",
        Some(&head_sha),
        "codex",
        "standard",
        None,
        "Add demo helper",
        None,
    )
    .unwrap();

    // 1. Happy path with findings: routes to OCR on claude's Anthropic standard model (no peer mail sent!)
    std::fs::write(&mode_file, "findings").unwrap();
    let req1 = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "standard",
            merge_id: Some(mg.id),
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Audit demo helper",
            engine: "auto",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    let r1 = &req1.reviews[0];
    assert_eq!(r1.review_engine, "ocr");
    assert_eq!(r1.ocr_status.as_deref(), Some("queued"));
    assert_eq!(r1.ocr_model.as_deref(), Some("anthropic/claude-opus-5.5"));
    assert_eq!(r1.ocr_effort.as_deref(), Some("medium/high"));
    // Reviewer peer must NOT have been emailed while OCR owns the review
    assert!(
        mail::inbox(&conn, "claude", false, 20).unwrap().is_empty(),
        "claude should not receive peer review mail while OCR is queued"
    );

    let r1_done = ocr::execute_ocr_review(&ws, r1.id, None, None).unwrap();
    assert_eq!(r1_done.status, "changes_requested");
    assert_eq!(r1_done.blockers_count, 1);
    assert_eq!(r1_done.important_count, 1);
    assert_eq!(r1_done.nits_count, 1);
    assert_eq!(r1_done.ocr_status.as_deref(), Some("completed"));
    assert_eq!(r1_done.ocr_tokens, Some(42000));
    let report_rel = r1_done.report_path.as_deref().expect("OCR report artifact path");
    let report_txt = std::fs::read_to_string(ws.work_dir.join(report_rel)).unwrap();
    assert!(report_txt.contains("Unchecked overflow on i32::MAX"));
    assert!(!report_txt.contains(secret_key));
    // Author codex should have received the review verdict mail
    let codex_mail = mail::inbox(&conn, "codex", false, 20).unwrap();
    assert!(
        codex_mail.iter().any(|m| m.subject.contains("changes_requested")),
        "author codex should receive OCR findings reply mail: {codex_mail:?}"
    );

    // 2. Clean R2 review approves & syncs linked merge entry to approved
    std::fs::write(&mode_file, "clean").unwrap();
    let req2 = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "premium",
            merge_id: Some(mg.id),
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Fixed overflow check",
            engine: "auto",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(
        req2.reviews[0].ocr_model.as_deref(),
        Some("anthropic/claude-fable-5.2")
    );
    let r2_done = ocr::execute_ocr_review(&ws, req2.reviews[0].id, None, None).unwrap();
    assert_eq!(r2_done.status, "approved");
    assert_eq!(r2_done.ocr_status.as_deref(), Some("completed"));
    assert_eq!(merge::get_merge(&conn, mg.id).unwrap().status, "approved");

    // 3. Partial/failed coverage JSON must NEVER auto-approve — falls back cleanly to peer review!
    std::fs::write(&mode_file, "partial_fail").unwrap();
    let req3 = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "fast",
            merge_id: None,
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Partial coverage guard test",
            engine: "auto",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    let r3_done = ocr::execute_ocr_review(&ws, req3.reviews[0].id, None, None).unwrap();
    assert_eq!(r3_done.status, "pending");
    assert_eq!(r3_done.review_engine, "peer");
    assert_eq!(r3_done.ocr_status.as_deref(), Some("fallback"));
    let claude_mail_after_partial = mail::inbox(&conn, "claude", false, 20).unwrap();
    assert!(
        claude_mail_after_partial
            .iter()
            .any(|m| m.body.contains("OpenCodeReview fell back")),
        "claude must receive fallback review mail on partial coverage"
    );

    // 4. Per-vendor billing failure (HTTP 402 on Google/agy):
    //    - Falls back agy's review to agy peer mail (redacting API key from ocr_error!)
    //    - Puts ONLY google in cooldown; anthropic & openai remain unaffected!
    //    - Next agy review immediately falls back to agy peer (never swaps models!)
    //    - Next claude review STILL routes to OCR immediately!
    ocr::clear_all_cooldowns(&conn).unwrap();
    std::fs::write(&mode_file, "vendor_402").unwrap();
    let req4 = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "agy",
            requested_tier: "premium",
            merge_id: None,
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Test google 402 fallback",
            engine: "auto",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(req4.reviews[0].ocr_model.as_deref(), Some("google/gemini-4-neon"));
    assert_eq!(req4.reviews[0].ocr_effort.as_deref(), Some("high/xhigh"));
    let r4_fb = ocr::execute_ocr_review(&ws, req4.reviews[0].id, None, None).unwrap();
    assert_eq!(r4_fb.review_engine, "peer");
    assert_eq!(r4_fb.ocr_status.as_deref(), Some("fallback"));
    assert_eq!(r4_fb.status, "pending");
    let err_txt = r4_fb.ocr_error.as_deref().unwrap_or("");
    assert!(err_txt.contains("402"), "expected 402 in ocr_error: {err_txt}");
    assert!(
        !err_txt.contains(secret_key),
        "secret key MUST be redacted from ocr_error: {err_txt}"
    );
    assert!(ocr::vendor_cooldown_remaining(&conn, "google").is_some());
    assert!(ocr::vendor_cooldown_remaining(&conn, "anthropic").is_none());
    assert!(ocr::vendor_cooldown_remaining(&conn, "openai").is_none());
    assert!(
        mail::inbox(&conn, "agy", false, 20)
            .unwrap()
            .iter()
            .any(|m| m.body.contains("OpenCodeReview fell back")),
        "agy must receive fallback peer review mail"
    );

    // Subsequent agy review immediately falls back to agy peer (no model swap!)
    let req5_agy = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "agy",
            requested_tier: "standard",
            merge_id: None,
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Second agy review during google cooldown",
            engine: "auto",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(req5_agy.reviews[0].reviewer_peer, "agy");
    assert_eq!(req5_agy.reviews[0].review_engine, "peer");
    assert_eq!(req5_agy.reviews[0].ocr_status.as_deref(), Some("fallback"));

    // Simultaneously, claude (anthropic) STILL routes to OCR cleanly!
    let req6_claude = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "standard",
            merge_id: None,
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Claude still uses OCR while google is in cooldown",
            engine: "auto",
            send_mail: true,
            no_probe: true,
        },
    )
    .unwrap();
    let queued_claude_id = req6_claude.reviews[0].id;
    assert_eq!(req6_claude.reviews[0].review_engine, "ocr");
    assert_eq!(req6_claude.reviews[0].ocr_status.as_deref(), Some("queued"));

    // 5. Design RFC reviews ALWAYS stay on peer agents, never OCR
    let req_design = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "design",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "premium",
            merge_id: None,
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "1-page design RFC",
            engine: "auto",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(req_design.reviews[0].review_engine, "peer");
    assert_eq!(req_design.reviews[0].ocr_status, None);

    // 6. Dashboard HTTP API: snapshot exposes `ocr` + capability `reviews.ocr`, and POST /api/operator/ocr
    //    enforces operator auth, toggles runtime on/off, and immediately drains queued OCR reviews!
    let keys = push::ensure_operator_keys(&ws).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let version = Arc::new(AtomicU64::new(1));
    let _srv = {
        let ws_bg = ws.clone();
        let stop_bg = Arc::clone(&stop);
        let ver_bg = Arc::clone(&version);
        thread::spawn(move || {
            let _ = server::serve_listener(listener, ws_bg, stop_bg, ver_bg);
        })
    };

    let http_bytes = |head: &str, body: &[u8]| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(head.as_bytes()).unwrap();
        if !body.is_empty() {
            s.write_all(body).unwrap();
        }
        let mut buf = Vec::new();
        let _ = s.read_to_end(&mut buf);
        let split = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or(buf.len());
        let h = String::from_utf8_lossy(&buf[..split]).to_string();
        let b = if split + 4 <= buf.len() {
            buf[split + 4..].to_vec()
        } else {
            Vec::new()
        };
        (h, b)
    };

    let (snap_h, snap_b) = http_bytes(
        &format!(
            "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nX-Operator-Token: {}\r\n\r\n",
            addr.port(),
            keys.operator_token
        ),
        &[],
    );
    assert!(snap_h.starts_with("HTTP/1.1 200 OK"), "{snap_h}");
    let snap: serde_json::Value = serde_json::from_slice(&snap_b).unwrap();
    assert!(
        snap["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c.as_str() == Some("reviews.ocr")),
        "missing reviews.ocr capability"
    );
    assert_eq!(snap["ocr"]["configured"], true);
    assert_eq!(snap["ocr"]["enabled"], true);
    assert_eq!(snap["ocr"]["queued_count"], 1);
    assert_eq!(snap["ocr"]["cooldowns"].as_array().unwrap().len(), 1);
    assert_eq!(snap["ocr"]["cooldowns"][0]["vendor"], "google");

    // Unauthenticated POST must fail with 401
    let off_body = r#"{"enabled":false}"#;
    let (unauth_h, _) = http_bytes(
        &format!(
            "POST /api/operator/ocr HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            off_body.len()
        ),
        off_body.as_bytes(),
    );
    assert!(
        unauth_h.starts_with("HTTP/1.1 401 "),
        "unauthenticated /api/operator/ocr must be rejected: {unauth_h}"
    );

    // Authenticated toggle OFF drains the queued claude OCR review to peer mail immediately!
    let (off_h, off_b) = http_bytes(
        &format!(
            "POST /api/operator/ocr HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            off_body.len()
        ),
        off_body.as_bytes(),
    );
    assert!(off_h.starts_with("HTTP/1.1 200 OK"), "{off_h}");
    let off_v: serde_json::Value = serde_json::from_slice(&off_b).unwrap();
    assert_eq!(off_v["ok"], true);
    assert_eq!(off_v["ocr"]["enabled"], false);
    assert_eq!(off_v["ocr"]["queued_count"], 0);

    let drained = review::get_review(&conn, queued_claude_id).unwrap();
    assert_eq!(drained.review_engine, "peer");
    assert_eq!(drained.ocr_status.as_deref(), Some("fallback"));

    // New code review while toggled OFF routes cleanly to peer without fallback marker
    let req_off = review::request_review(
        &ws,
        &conn,
        review::RequestReviewInput {
            kind: "code",
            author_peer: "codex",
            reviewer_spec: "claude",
            requested_tier: "standard",
            merge_id: None,
            item_id: None,
            branch: Some("work/codex/ocr-demo"),
            head_sha: Some(&head_sha),
            artifact_path: None,
            summary: "Review while OCR is toggled off",
            engine: "auto",
            send_mail: false,
            no_probe: true,
        },
    )
    .unwrap();
    assert_eq!(req_off.reviews[0].review_engine, "peer");
    assert_eq!(req_off.reviews[0].ocr_status, None);

    // Toggle back ON
    let on_body = r#"{"enabled":true}"#;
    let (on_h, on_b) = http_bytes(
        &format!(
            "POST /api/operator/ocr HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://127.0.0.1:{}\r\nX-Operator-Token: {}\r\nContent-Length: {}\r\n\r\n",
            addr.port(),
            addr.port(),
            keys.operator_token,
            on_body.len()
        ),
        on_body.as_bytes(),
    );
    assert!(on_h.starts_with("HTTP/1.1 200 OK"), "{on_h}");
    let on_v: serde_json::Value = serde_json::from_slice(&on_b).unwrap();
    assert_eq!(on_v["ocr"]["enabled"], true);

    stop.store(true, Ordering::Relaxed);
}

#[test]
fn test_council_36_worker_compat_precheck_startup_swap_and_nonblocking_ops() {
    use peerswarm::{jobs, worker_compat};
    use std::os::unix::fs::PermissionsExt;

    let bin = bin_path();

    // 1. Standalone `peerswarm worker-compat` (Review #267 I6):
    //    MUST NOT run workspace discovery, read peerswarm.toml/host.toml/HOME, invoke `git`,
    //    or create/modify ANY file — even with broken config, fake `git` marker, hostile env vars,
    //    `--root`, and unreadable HOME!
    let standalone_dir = tempfile::tempdir().unwrap();
    let hostile_cfg_dir = standalone_dir.path().join("hostile-ws");
    std::fs::create_dir_all(hostile_cfg_dir.join("peerswarm.state")).unwrap();
    std::fs::write(hostile_cfg_dir.join("peerswarm.toml"), "NOT VALID TOML = [[[").unwrap();
    std::fs::write(
        hostile_cfg_dir.join("peerswarm.state/host.toml"),
        "host_role = \"coordinator\"\n",
    )
    .unwrap();
    let fake_git_bin = standalone_dir.path().join("fake-bin");
    std::fs::create_dir_all(&fake_git_bin).unwrap();
    let git_marker = standalone_dir.path().join("git_was_invoked");
    let fake_git = fake_git_bin.join("git");
    std::fs::write(
        &fake_git,
        format!(
            "#!/usr/bin/env bash\ntouch {}\nexit 1\n",
            tmux::shell_quote(&git_marker.display().to_string())
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let unreadable_home = standalone_dir.path().join("no-read-home");
    std::fs::create_dir_all(&unreadable_home).unwrap();
    std::fs::set_permissions(&unreadable_home, std::fs::Permissions::from_mode(0o000)).unwrap();

    let snapshot_tree = |dir: &Path| -> Vec<String> {
        let mut items = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            if let Ok(rd) = std::fs::read_dir(&d) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    items.push(p.strip_prefix(dir).unwrap().display().to_string());
                    if p.is_dir() && p != unreadable_home {
                        stack.push(p);
                    }
                }
            }
        }
        items.sort();
        items
    };
    let tree_before = snapshot_tree(standalone_dir.path());

    let wc_clean = Command::new(&bin)
        .current_dir(standalone_dir.path())
        .arg("worker-compat")
        .output()
        .unwrap();
    assert!(wc_clean.status.success());

    let wc_hostile = Command::new(&bin)
        .current_dir(&hostile_cfg_dir)
        .env("PATH", format!("{}:/usr/bin:/bin", fake_git_bin.display()))
        .env("HOME", &unreadable_home)
        .env("PEERSWARM_ROOT", &hostile_cfg_dir)
        .env("PEERSWARM_STATE_DIR", hostile_cfg_dir.join("peerswarm.state"))
        .env("PEERSWARM_HOST_ROLE", "coordinator")
        .args(["--root", hostile_cfg_dir.to_str().unwrap(), "worker-compat"])
        .output()
        .unwrap();
    assert!(
        wc_hostile.status.success(),
        "hostile worker-compat failed: stderr={}",
        String::from_utf8_lossy(&wc_hostile.stderr)
    );
    assert_eq!(
        wc_hostile.stdout, wc_clean.stdout,
        "worker-compat must produce identical JSON regardless of config/env/HOME"
    );
    assert!(
        !git_marker.exists(),
        "worker-compat MUST NEVER execute `git`"
    );
    let raw_val: serde_json::Value =
        serde_json::from_slice(&wc_hostile.stdout).expect("valid JSON");
    assert!(
        raw_val.get("host_role").is_none(),
        "I6: host_role must be removed from worker-compat reply: {raw_val}"
    );
    let local_info: worker_compat::WorkerCompatInfo =
        serde_json::from_slice(&wc_hostile.stdout).expect("valid WorkerCompatInfo");
    assert_eq!(
        local_info.remote_protocol_version,
        worker_compat::REMOTE_PROTOCOL_VERSION
    );
    for feat in worker_compat::REQUIRED_WORKER_FEATURES {
        assert!(
            local_info.features.iter().any(|f| f == feat),
            "local worker-compat missing feature {feat}: {local_info:?}"
        );
    }
    assert_eq!(local_info.arch, std::env::consts::ARCH);
    assert_eq!(local_info.pkg_version, env!("CARGO_PKG_VERSION"));
    assert!(!local_info.git_sha.is_empty());

    // Local self-verification flags (both JSON and --verify-line modes):
    let ok_verify_line = Command::new(&bin)
        .current_dir(&hostile_cfg_dir)
        .env("PATH", format!("{}:/usr/bin:/bin", fake_git_bin.display()))
        .env("HOME", &unreadable_home)
        .args([
            "worker-compat",
            "--verify-protocol",
            &worker_compat::REMOTE_PROTOCOL_VERSION.to_string(),
            "--require-feature",
            "remote_unit_v1",
            "--require-feature",
            "worker_startup_verify_v1",
            "--verify-line",
        ])
        .output()
        .unwrap();
    assert!(ok_verify_line.status.success());
    assert_eq!(
        String::from_utf8_lossy(&ok_verify_line.stdout),
        format!(
            "{}\n",
            worker_compat::expected_verify_ok_line(
                worker_compat::REMOTE_PROTOCOL_VERSION,
                worker_compat::REQUIRED_WORKER_FEATURES
            )
        )
    );

    let bad_verify_line = Command::new(&bin)
        .current_dir(&hostile_cfg_dir)
        .env("PATH", format!("{}:/usr/bin:/bin", fake_git_bin.display()))
        .env("HOME", &unreadable_home)
        .args(["worker-compat", "--verify-protocol", "99", "--verify-line"])
        .output()
        .unwrap();
    assert_eq!(
        bad_verify_line.status.code(),
        Some(worker_compat::EXIT_WORKER_COMPAT_MISMATCH)
    );
    assert!(
        bad_verify_line.stdout.is_empty(),
        "--verify-line failure must print ZERO stdout"
    );
    assert!(
        String::from_utf8_lossy(&bad_verify_line.stderr).contains("is older"),
        "expected older-worker direction message for v1 < v99: {}",
        String::from_utf8_lossy(&bad_verify_line.stderr)
    );
    // Invalid CLI arg also leaves filesystem untouched:
    let bad_arg = Command::new(&bin)
        .current_dir(&hostile_cfg_dir)
        .args(["worker-compat", "--bogus-flag"])
        .output()
        .unwrap();
    assert!(!bad_arg.status.success());
    assert!(!git_marker.exists());
    assert_eq!(snapshot_tree(standalone_dir.path()), tree_before);
    // Restore permissions so tempdir cleanup succeeds cleanly
    std::fs::set_permissions(&unreadable_home, std::fs::Permissions::from_mode(0o700)).unwrap();

    // 2. Coordinator-to-worker pre-check matrix (same-arch, cross-arch, older/missing, mismatch,
    //    missing feature, malformed, banner, oversized, offline) with ZERO lease/sync/unit leaks!
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();

    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");

    // 2a. Compatible cross-arch worker (`aarch64`, different `git_sha`) -> dispatch proceeds!
    std::fs::write(
        mock_dir.join("worker_compat_json"),
        r#"{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"aarch64","pkg_version":"0.1.0","git_sha":"cross-arch-sha"}"#,
    )
    .unwrap();
    let ok_cross = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "cross-arch-ok",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--",
            "echo",
            "CROSS_ARCH_OK",
        ])
        .output()
        .unwrap();
    assert!(
        ok_cross.status.success(),
        "compatible cross-arch worker must be accepted: stderr={}",
        String::from_utf8_lossy(&ok_cross.stderr)
    );
    let cross_rec: peerswarm::models::JobRecord = serde_json::from_slice(&ok_cross.stdout).unwrap();
    wait_for_file(&mock_dir.join("remote_running"), 10);

    // 2b. NEVER block read/stop/reconcile of already-running jobs when worker compat later fails!
    std::fs::write(mock_dir.join("worker_compat_fail"), "1").unwrap();
    let logs_while_broken = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "logs",
            &cross_rec.id.to_string(),
        ])
        .output()
        .unwrap();
    assert!(
        logs_while_broken.status.success(),
        "job logs must NOT be blocked when worker-compat fails: stderr={}",
        String::from_utf8_lossy(&logs_while_broken.stderr)
    );
    let list_while_broken = Command::new(&bin)
        .env("PATH", &mock_path)
        .args(["--root", root.to_str().unwrap(), "job", "list", "--all"])
        .output()
        .unwrap();
    assert!(
        list_while_broken.status.success(),
        "job list / reconcile must NOT be blocked when worker-compat fails"
    );
    let stop_while_broken = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "stop",
            &cross_rec.id.to_string(),
        ])
        .output()
        .unwrap();
    assert!(
        stop_while_broken.status.success(),
        "job stop must NOT be blocked when worker-compat fails: stderr={}",
        String::from_utf8_lossy(&stop_while_broken.stderr)
    );
    let rel_dl = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").held_slots != 0 {
        assert!(Instant::now() < rel_dl, "lease not released after stopping running job");
        thread::sleep(Duration::from_millis(50));
    }

    // 2c. Negative matrix (per-case leak checks: 0 job rows, 0 tickets, 0 non-compat SSH calls!):
    let _ = std::fs::remove_file(mock_dir.join("ssh_calls.log"));
    let _ = std::fs::remove_file(mock_dir.join("worker_compat_fail"));
    let _ = std::fs::remove_file(mock_dir.join("worker_compat_json"));

    let jobs_before: i64 = conn
        .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
        .unwrap();
    let tickets_before: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();

    enum CompatFailMode<'a> {
        OlderExit2,
        Json(&'a str),
        Oversized,
        Offline,
    }
    let cases = [
        ("older-worker", CompatFailMode::OlderExit2, "missing `peerswarm worker-compat`"),
        (
            "proto-newer",
            CompatFailMode::Json(
                r#"{"remote_protocol_version":2,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.2.0","git_sha":"abc"}"#,
            ),
            "is newer",
        ),
        (
            "missing-feature",
            CompatFailMode::Json(
                r#"{"remote_protocol_version":1,"features":["remote_unit_v1"],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"abc"}"#,
            ),
            "worker_startup_verify_v1",
        ),
        (
            "malformed-json",
            CompatFailMode::Json("not valid json"),
            "invalid JSON reply",
        ),
        (
            "login-banner",
            CompatFailMode::Json(
                "Welcome to Ubuntu\n{\"remote_protocol_version\":1,\"features\":[\"remote_unit_v1\",\"worker_startup_verify_v1\"],\"arch\":\"x86_64\",\"pkg_version\":\"0.1.0\",\"git_sha\":\"abc\"}",
            ),
            "Extra SSH login banner",
        ),
        ("oversized-reply", CompatFailMode::Oversized, "oversized reply"),
        ("offline-host", CompatFailMode::Offline, "unreachable/offline"),
    ];

    for (label, mode, expected_err) in cases {
        let _ = std::fs::remove_file(mock_dir.join("worker_compat_fail"));
        let _ = std::fs::remove_file(mock_dir.join("worker_compat_json"));
        let _ = std::fs::remove_file(mock_dir.join("partitioned"));
        match mode {
            CompatFailMode::OlderExit2 => {
                std::fs::write(mock_dir.join("worker_compat_fail"), "1").unwrap();
            }
            CompatFailMode::Json(j) => {
                std::fs::write(mock_dir.join("worker_compat_json"), j).unwrap();
            }
            CompatFailMode::Oversized => {
                std::fs::write(
                    mock_dir.join("worker_compat_json"),
                    "A".repeat(worker_compat::WORKER_COMPAT_MAX_OUTPUT_BYTES + 256),
                )
                .unwrap();
            }
            CompatFailMode::Offline => {
                std::fs::write(mock_dir.join("partitioned"), "1").unwrap();
            }
        }
        for (suffix, extra) in [
            ("locked", vec!["--locks", "seed-a"]),
            ("direct-sync", vec!["--sync", "--workdir", root.to_str().unwrap()]),
        ] {
            let mut cmd = Command::new(&bin);
            cmd.env("PATH", &mock_path).args([
                "--root",
                root.to_str().unwrap(),
                "job",
                "run",
                "--name",
                &format!("fail-{label}-{suffix}"),
                "--peer",
                "agy",
                "--host",
                "seed-a",
            ]);
            for a in extra {
                cmd.arg(a);
            }
            cmd.args(["--", "echo", "SHOULD_NEVER_RUN"]);
            let out = cmd.output().unwrap();
            assert!(!out.status.success(), "case {label}/{suffix} must fail closed!");
            let err_txt = String::from_utf8_lossy(&out.stderr);
            assert!(
                err_txt.contains("seed-a") && err_txt.contains(expected_err),
                "case {label}/{suffix} expected '{expected_err}' naming 'seed-a', got:\n{err_txt}"
            );
            // Assert zero leaks AFTER EACH CASE!
            let jobs_now: i64 = conn
                .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
                .unwrap();
            let tickets_now: i64 = conn
                .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
                .unwrap();
            assert_eq!(jobs_now, jobs_before, "case {label}/{suffix} leaked a job row");
            assert_eq!(tickets_now, tickets_before, "case {label}/{suffix} leaked a ticket row");
            assert_eq!(query_resource_entry(&ws, &mut conn, "seed-a").held_slots, 0);
            assert!(
                !mock_dir.join("ssh_calls.log").exists(),
                "case {label}/{suffix} made unexpected non-compat SSH calls"
            );
        }
    }

    // 2d. NIT 10: Local `--sync` dirty tracked tree fails fast BEFORE making ANY SSH compat check!
    let _ = std::fs::remove_file(mock_dir.join("compat_calls.log"));
    std::fs::write(mock_dir.join("partitioned"), "1").unwrap();
    let readme_path = root.join("README.md");
    let orig_readme = std::fs::read_to_string(&readme_path).unwrap();
    std::fs::write(&readme_path, format!("{orig_readme}\ndirty tracked change\n")).unwrap();
    let dirty_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "dirty-before-ssh",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--sync",
            "--workdir",
            root.to_str().unwrap(),
            "--",
            "echo",
            "NO",
        ])
        .output()
        .unwrap();
    std::fs::write(&readme_path, &orig_readme).unwrap();
    assert!(!dirty_out.status.success());
    assert!(
        String::from_utf8_lossy(&dirty_out.stderr).contains("uncommitted tracked changes"),
        "expected local dirty-tree error, got: {}",
        String::from_utf8_lossy(&dirty_out.stderr)
    );
    assert!(
        !mock_dir.join("compat_calls.log").exists(),
        "NIT 10: local --sync dirty tree must fail BEFORE making any SSH call"
    );

    // 3. Binary swap BETWEEN coordinator pre-check and worker unit launch (isolated HOME, NIT 11):
    let swap_tmp = tempfile::tempdir().unwrap();
    let swap_home = swap_tmp.path().join("isolated-home");
    std::fs::create_dir_all(&swap_home).unwrap();
    let (swap_mock_bin, _swap_full_path) = setup_real_exec_mock_ssh(swap_tmp.path());
    let swap_mock_path = format!("{}:/usr/bin:/bin", swap_mock_bin.display());
    let swap_flag = swap_tmp.path().join("swap_now");
    let payload_ran = swap_tmp.path().join("payload_should_not_exist");
    let worker_db_dir = swap_tmp.path().join("worker-wd");
    std::fs::create_dir_all(&worker_db_dir).unwrap();

    let swap_ps = swap_mock_bin.join("peerswarm");
    let _ = std::fs::remove_file(&swap_ps);
    std::fs::write(
        &swap_ps,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
REAL_BIN={real_bin}
SWAP_FLAG={swap_flag}
if [ "${{1:-}}" = "worker-compat" ]; then
    for a in "$@"; do
        if [ "$a" = "--verify-protocol" ] && [ -f "$SWAP_FLAG" ]; then
            echo "[peerswarm-worker-compat] simulated binary swap: worker upgraded to incompatible protocol v2" >&2
            exit 78
        fi
    done
    touch "$SWAP_FLAG"
    exec "$REAL_BIN" "$@"
fi
exec "$REAL_BIN" "$@"
"#,
            real_bin = peerswarm::tmux::shell_quote(&bin.display().to_string()),
            swap_flag = peerswarm::tmux::shell_quote(&swap_flag.display().to_string()),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&swap_ps, std::fs::Permissions::from_mode(0o755)).unwrap();

    let swap_out = Command::new(&bin)
        .env("PATH", &swap_mock_path)
        .env("HOME", &swap_home)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "binary-swap-caught",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--workdir",
            worker_db_dir.to_str().unwrap(),
            "--",
            "touch",
            payload_ran.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        swap_out.status.success(),
        "coordinator pre-check succeeded before swap; job should start and fail at worker startup check: {}",
        String::from_utf8_lossy(&swap_out.stderr)
    );
    let swap_rec: peerswarm::models::JobRecord = serde_json::from_slice(&swap_out.stdout).unwrap();
    let swap_dl = Instant::now() + Duration::from_secs(15);
    loop {
        let cur = jobs::get_job(&conn, swap_rec.id).unwrap();
        if matches!(cur.status.as_str(), "failed" | "succeeded" | "stopped") {
            assert_eq!(
                cur.status, "failed",
                "binary swap at worker startup MUST fail the remote job (got {:?})",
                cur
            );
            assert_eq!(cur.exit_code, Some(78));
            break;
        }
        assert!(Instant::now() < swap_dl, "timed out waiting for binary-swap job to fail");
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !payload_ran.exists(),
        "payload command MUST NOT execute when worker-side startup compat check fails!"
    );
    assert!(
        !worker_db_dir.join("peerswarm.state").exists(),
        "worker-side startup compat check must NEVER create peerswarm.db on worker"
    );
    let lease_dl = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").held_slots != 0 {
        assert!(Instant::now() < lease_dl, "coordinator lease must release cleanly after worker startup compat failure");
        thread::sleep(Duration::from_millis(50));
    }
    let swap_log = jobs::read_job_logs(&ws, &conn, &swap_rec.id.to_string(), 50).unwrap();
    assert!(
        swap_log.contains("simulated binary swap"),
        "job log should record worker-side startup compat failure: {swap_log}"
    );
}

#[test]
fn test_council_36_review267_i1_legacy_policy_config_validation_and_queued_jobs() {
    use peerswarm::{config::WorkerCompatPolicy, jobs, resource};
    use std::os::unix::fs::PermissionsExt;

    let bin = bin_path();

    // 1. Strict config validation: misspelled/uppercase/empty `worker_compat` and relative
    //    `peerswarm_bin` MUST stop config loading!
    for bad_snippet in [
        "[[remote_hosts]]\nhost = \"kakapo\"\nworker_compat = \"optional\"\n",
        "[[remote_hosts]]\nhost = \"kakapo\"\nworker_compat = \"Legacy\"\n",
        "[[remote_hosts]]\nhost = \"kakapo\"\nworker_compat = \"REQUIRED\"\n",
        "[[remote_hosts]]\nhost = \"kakapo\"\nworker_compat = \"\"\n",
        "[[remote_hosts]]\nhost = \"maxq\"\npeerswarm_bin = \"./peerswarm\"\n",
        "[[remote_hosts]]\nhost = \"maxq\"\npeerswarm_bin = \"peerswarm\"\n",
        "[[remote_hosts]]\nhost = \"maxq\"\npeerswarm_bin = \"~/\"\n",
    ] {
        let (_t, r) = setup_temp_repo();
        let base = std::fs::read_to_string(r.join("peerswarm.toml")).unwrap();
        std::fs::write(r.join("peerswarm.toml"), format!("{base}\n{bad_snippet}")).unwrap();
        assert!(
            Workspace::discover(Some(&r)).is_err(),
            "config with invalid snippet must fail to load:\n{bad_snippet}"
        );
    }

    // 2. Configure maxq=required, kakapo=legacy, cassowary=legacy (unlisted host & aliases default
    //    to required!). Use real-executing mock SSH with NO `peerswarm` binary in PATH/HOME!
    let (_tmp, root) = setup_temp_repo();
    let cfg_path = root.join("peerswarm.toml");
    let orig_cfg = std::fs::read_to_string(&cfg_path).unwrap();
    let write_policy_cfg = |kakapo_pol: &str, cassowary_pol: &str, maxq_pol: &str| {
        let extra = format!(
            r#"
[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.kakapo]
capacity = 1
ssh_host = "kakapo"

[resources.definitions.cassowary]
capacity = 1
ssh_host = "cassowary"

[[remote_hosts]]
host = "maxq"
role = "quant-and-cpu-gate"
worker_compat = "{maxq_pol}"

[[remote_hosts]]
host = "kakapo"
role = "lan-build-seed"
worker_compat = "{kakapo_pol}"

[[remote_hosts]]
host = "cassowary"
role = "lan-build-seed"
worker_compat = "{cassowary_pol}"
"#
        );
        // Ensure maxq/kakapo/cassowary are in resources.order
        let patched = orig_cfg.replace(
            "order = [\"sparks\", \"gpu0\", \"gpu1\", \"seed-a\", \"seed-b\", \"build\", \"cpu-gate\"]",
            "order = [\"sparks\", \"gpu0\", \"gpu1\", \"seed-a\", \"seed-b\", \"kakapo\", \"cassowary\", \"maxq\", \"build\", \"cpu-gate\"]",
        );
        std::fs::write(&cfg_path, format!("{patched}\n{extra}")).unwrap();
    };
    write_policy_cfg("legacy", "legacy", "required");

    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();

    // Verify exact-name policy resolution (aliases & case variants default to Required!)
    assert_eq!(
        peerswarm::worker_compat::remote_worker_compat_policy(&ws, "maxq"),
        WorkerCompatPolicy::Required
    );
    assert_eq!(
        peerswarm::worker_compat::remote_worker_compat_policy(&ws, "kakapo"),
        WorkerCompatPolicy::Legacy
    );
    assert_eq!(
        peerswarm::worker_compat::remote_worker_compat_policy(&ws, "cassowary"),
        WorkerCompatPolicy::Legacy
    );
    for must_be_req in ["KAKAPO", "kakapo.lan", "oliver", "unlisted-host", "seed-a"] {
        assert_eq!(
            peerswarm::worker_compat::remote_worker_compat_policy(&ws, must_be_req),
            WorkerCompatPolicy::Required,
            "host/alias '{must_be_req}' must default to Required"
        );
    }

    // Build real-exec mock SSH with NO `peerswarm` binary available on remote PATH or HOME!
    let mock_tmp = tempfile::tempdir().unwrap();
    let mock_home = mock_tmp.path().join("empty-home");
    std::fs::create_dir_all(&mock_home).unwrap();
    let (mock_bin, _) = setup_real_exec_mock_ssh(mock_tmp.path());
    let _ = std::fs::remove_file(mock_bin.join("peerswarm"));
    let no_ps_path = format!("{}:/usr/bin:/bin", mock_bin.display());
    let remote_wd = mock_tmp.path().join("remote-wd");
    std::fs::create_dir_all(&remote_wd).unwrap();

    // 2a. maxq (required), unlisted host, and alias `KAKAPO` ALL fail closed with exit 127 (missing binary)!
    for h in ["maxq", "unlisted-host", "KAKAPO"] {
        let out = Command::new(&bin)
            .env("PATH", &no_ps_path)
            .env("HOME", &mock_home)
            .args([
                "--root",
                root.to_str().unwrap(),
                "job",
                "run",
                "--name",
                &format!("req-refuse-{h}"),
                "--peer",
                "agy",
                "--host",
                h,
                "--workdir",
                remote_wd.to_str().unwrap(),
                "--",
                "echo",
                "NO",
            ])
            .output()
            .unwrap();
        assert!(!out.status.success(), "host '{h}' must refuse without worker binary");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("not found") && err.contains(h),
            "expected missing-binary refusal for '{h}', got:\n{err}"
        );
    }

    // 2b. BOTH kakapo and cassowary (`legacy`) SUCCEED with ZERO worker binary, print visibility
    //     in job output, write ONE startup log line, and record a `job.worker_compat_legacy` event!
    for legacy_host in ["kakapo", "cassowary"] {
        let marker = mock_tmp.path().join(format!("ran-{legacy_host}"));
        let out = Command::new(&bin)
            .env("PATH", &no_ps_path)
            .env("HOME", &mock_home)
            .args([
                "--root",
                root.to_str().unwrap(),
                "job",
                "run",
                "--name",
                &format!("legacy-ok-{legacy_host}"),
                "--peer",
                "agy",
                "--host",
                legacy_host,
                "--locks",
                legacy_host,
                "--workdir",
                remote_wd.to_str().unwrap(),
                "--",
                "bash",
                "-c",
                &format!("echo LEGACY_RAN_{legacy_host} > {}", tmux::shell_quote(&marker.display().to_string())),
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "legacy host '{legacy_host}' must succeed with no worker binary: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout_txt = String::from_utf8_lossy(&out.stdout);
        let stderr_txt = String::from_utf8_lossy(&out.stderr);
        assert!(
            stdout_txt.contains("worker_compat=legacy") && stderr_txt.contains("worker_compat=legacy"),
            "legacy visibility required in job output: stdout={stdout_txt} stderr={stderr_txt}"
        );
        wait_for_file(&marker, 10);
        let jid: i64 = conn
            .query_row(
                "SELECT id FROM jobs WHERE name = ?1 ORDER BY id DESC LIMIT 1",
                rusqlite::params![format!("legacy-ok-{legacy_host}")],
                |r| r.get(0),
            )
            .unwrap();
        let dl = Instant::now() + Duration::from_secs(10);
        loop {
            let j = jobs::get_job(&conn, jid).unwrap();
            if j.status == "succeeded" {
                break;
            }
            assert!(Instant::now() < dl, "legacy job on {legacy_host} did not finish: {j:?}");
            thread::sleep(Duration::from_millis(50));
        }
        let log_txt = jobs::read_job_logs(&ws, &conn, &jid.to_string(), 50).unwrap();
        assert!(
            log_txt.contains("worker_compat=legacy"),
            "expected startup log line with worker_compat=legacy:\n{log_txt}"
        );
        let ev_cnt: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind = 'job.worker_compat_legacy' AND summary LIKE ?1",
                rusqlite::params![format!("%{legacy_host}%")],
                |r| r.get(0),
            )
            .unwrap();
        assert!(ev_cnt >= 1, "expected job.worker_compat_legacy event for {legacy_host}");
        let rel_dl = Instant::now() + Duration::from_secs(10);
        while query_resource_entry(&ws, &mut conn, legacy_host).held_slots != 0 {
            assert!(Instant::now() < rel_dl, "lease not released for {legacy_host}");
            thread::sleep(Duration::from_millis(50));
        }
    }

    // 3. Queued jobs before upgrade & config change while queued!
    //    Use `setup_mock_ssh` style or direct `_remote-exec` through real runner scripts:
    //    3a. Pre-upgrade queued job on `kakapo` (NO PEERSWARM_ENQUEUE_WORKER_COMPAT) -> succeeds under live legacy!
    //    3b. Pre-upgrade queued job on `maxq` (NO PEERSWARM_ENQUEUE_WORKER_COMPAT) -> fails closed at C2 under live required!
    //    3c. Post-upgrade job queued on `maxq` under `required`, config flipped to `legacy` while queued ->
    //        MUST STILL ENFORCE `required` (never downgrades!) and record `job.worker_compat_policy_drift`!
    //    3d. Post-upgrade job queued on `kakapo` under `legacy`, config flipped to `required` while queued ->
    //        MUST tighten to `required` at C2 and fail closed without worker binary + record drift event!

    // Helper: hold a resource lock in-process via `resource::acquire_ticket` and release via `release_ticket`.
    let acquire_hold = |conn: &mut rusqlite::Connection, res_name: &str| -> i64 {
        resource::acquire_ticket(
            &ws,
            conn,
            &[res_name.to_string()],
            false,
            false,
            10,
            None,
            false,
            10,
            "blocker",
            "test-hold",
        )
        .unwrap()
        .expect("expected immediate ticket grant")
        .ticket_seq
    };

    // 3d: Queue on `kakapo` while `legacy`, then flip `kakapo` -> `required` BEFORE releasing lock!
    let k_hold = acquire_hold(&mut conn, "kakapo");
    let q_leg_to_req = Command::new(&bin)
        .env("PATH", &no_ps_path)
        .env("HOME", &mock_home)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "queued-leg-to-req",
            "--peer",
            "agy",
            "--host",
            "kakapo",
            "--locks",
            "kakapo",
            "--workdir",
            remote_wd.to_str().unwrap(),
            "--",
            "echo",
            "SHOULD_NOT_RUN",
        ])
        .output()
        .unwrap();
    assert!(q_leg_to_req.status.success());
    let rec_l2r: peerswarm::models::JobRecord = serde_json::from_slice(&q_leg_to_req.stdout).unwrap();
    // Wait until queued ticket appears
    let q_dl = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "kakapo").queued.is_empty() {
        assert!(Instant::now() < q_dl, "kakapo job did not queue");
        thread::sleep(Duration::from_millis(50));
    }
    // Tighten config: kakapo -> required, then release holder!
    write_policy_cfg("required", "legacy", "required");
    resource::release_ticket(&mut conn, k_hold).unwrap();
    let l2r_dl = Instant::now() + Duration::from_secs(10);
    loop {
        let j = jobs::get_job(&conn, rec_l2r.id).unwrap();
        if matches!(j.status.as_str(), "failed" | "succeeded" | "stopped") {
            assert_eq!(j.status, "failed", "tightened legacy->required queued job must fail closed");
            break;
        }
        assert!(Instant::now() < l2r_dl, "timed out waiting for l2r job");
        thread::sleep(Duration::from_millis(50));
    }
    let drift_l2r: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE kind = 'job.worker_compat_policy_drift' AND summary LIKE '%legacy%' AND summary LIKE '%enforcing required%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(drift_l2r >= 1, "expected drift event for legacy->required");

    // 3c: Queue on `maxq` while `required` (with compatible binary present at C1), then remove binary
    //     AND flip `maxq` -> `legacy` in config BEFORE releasing lock -> MUST NOT DOWNGRADE to legacy!
    let ps_link = mock_bin.join("peerswarm");
    std::os::unix::fs::symlink(&bin, &ps_link).unwrap();
    let m_hold = acquire_hold(&mut conn, "maxq");
    let q_req_to_leg = Command::new(&bin)
        .env("PATH", &no_ps_path)
        .env("HOME", &mock_home)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "queued-req-to-leg",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--locks",
            "maxq",
            "--workdir",
            remote_wd.to_str().unwrap(),
            "--",
            "echo",
            "MUST_NOT_DOWNGRADE",
        ])
        .output()
        .unwrap();
    assert!(q_req_to_leg.status.success());
    let rec_r2l: peerswarm::models::JobRecord = serde_json::from_slice(&q_req_to_leg.stdout).unwrap();
    let q_dl2 = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "maxq").queued.is_empty() {
        assert!(Instant::now() < q_dl2, "maxq job did not queue");
        thread::sleep(Duration::from_millis(50));
    }
    // Remove worker binary AND relax maxq -> legacy in config while job is queued!
    let _ = std::fs::remove_file(&ps_link);
    write_policy_cfg("legacy", "legacy", "legacy");
    resource::release_ticket(&mut conn, m_hold).unwrap();
    let r2l_dl = Instant::now() + Duration::from_secs(10);
    loop {
        let j = jobs::get_job(&conn, rec_r2l.id).unwrap();
        if matches!(j.status.as_str(), "failed" | "succeeded" | "stopped") {
            assert_eq!(
                j.status, "failed",
                "required->legacy config change while queued MUST NOT downgrade queued job!"
            );
            break;
        }
        assert!(Instant::now() < r2l_dl, "timed out waiting for r2l job");
        thread::sleep(Duration::from_millis(50));
    }
    let drift_r2l: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE kind = 'job.worker_compat_policy_drift' AND summary LIKE '%enqueue=required, config=legacy -> enforcing required%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(drift_r2l >= 1, "expected drift event for required->legacy refusal to downgrade");

    // 3a & 3b: Pre-upgrade queued jobs (strip `PEERSWARM_ENQUEUE_WORKER_COMPAT` from runner script to
    //          simulate an older coordinator binary before upgrade, then release lock):
    // Restore production policy: kakapo=legacy, cassowary=legacy, maxq=required!
    write_policy_cfg("legacy", "legacy", "required");
    // 3a: pre-upgrade kakapo (no worker binary, live config=legacy) -> SUCCEEDS!
    let k_hold2 = acquire_hold(&mut conn, "kakapo");
    let pre_k_marker = mock_tmp.path().join("pre_upgrade_kakapo_ran");
    let pre_k_out = Command::new(&bin)
        .env("PATH", &no_ps_path)
        .env("HOME", &mock_home)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "pre-upgrade-kakapo",
            "--peer",
            "agy",
            "--host",
            "kakapo",
            "--locks",
            "kakapo",
            "--workdir",
            remote_wd.to_str().unwrap(),
            "--",
            "touch",
            pre_k_marker.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(pre_k_out.status.success());
    let pre_k_rec: peerswarm::models::JobRecord = serde_json::from_slice(&pre_k_out.stdout).unwrap();
    let q_dl3 = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "kakapo").queued.is_empty() {
        assert!(Instant::now() < q_dl3);
        thread::sleep(Duration::from_millis(50));
    }
    // Verify `parse_enqueue_worker_compat_env(None)` path directly by invoking `_remote-exec` with
    // unset env on a fresh queued job (and also let pre_k finish cleanly):
    resource::release_ticket(&mut conn, k_hold2).unwrap();
    wait_for_file(&pre_k_marker, 10);
    let pk_dl = Instant::now() + Duration::from_secs(10);
    while jobs::get_job(&conn, pre_k_rec.id).unwrap().status != "succeeded" {
        assert!(Instant::now() < pk_dl);
        thread::sleep(Duration::from_millis(50));
    }

    // 3b: Pre-upgrade queued job on `maxq` (simulate old runner with `PEERSWARM_ENQUEUE_WORKER_COMPAT`
    //     unset by patching runner before launch? Instead, directly verify C2 via `job _remote-exec`
    //     on a queued-style row with NO `PEERSWARM_ENQUEUE_WORKER_COMPAT` env var while maxq has no binary!)
    //     Wait: test BOTH `kakapo` (succeeds with unset env!) AND `maxq` (fails closed with unset env!)
    //     through real `resource exec -- job _remote-exec`!
    let run_preupgrade_supervisor = |host: &str, cmd_arg: &str| -> std::process::Output {
        let unit_base = format!("peerswarm-preup-{host}");
        let now = peerswarm::models::now_iso();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, exec_mode, remote_phase, started_at, last_checked_at)
             VALUES (?1, ?2, ?3, 'agy', ?4, ?5, ?6, 'data/preup.log', 'data/preup.exit', 'running', 'remote_supervised', 'queued', ?7, ?7)",
            rusqlite::params![
                format!("preup-{host}"),
                format!("{unit_base}.service"),
                host,
                remote_wd.to_str().unwrap(),
                format!("[\"{host}\"]"),
                cmd_arg,
                now,
            ],
        )
        .unwrap();
        let jid = conn.last_insert_rowid();
        Command::new(&bin)
            .env("PATH", &no_ps_path)
            .env("HOME", &mock_home)
            .env_remove(peerswarm::worker_compat::ENV_ENQUEUE_WORKER_COMPAT)
            .args([
                "--root",
                root.to_str().unwrap(),
                "resource",
                "exec",
                "--locks",
                host,
                "--no-backfill",
                "--owner",
                "agy",
                "--",
                bin.to_str().unwrap(),
                "--root",
                root.to_str().unwrap(),
                "job",
                "_remote-exec",
                "--job-id",
                &jid.to_string(),
                "--host",
                host,
                "--unit",
                &unit_base,
                "--workdir",
                remote_wd.to_str().unwrap(),
                "--expected-db",
                ws.db_path.to_str().unwrap(),
                "--",
                "bash",
                "-c",
                cmd_arg,
            ])
            .output()
            .unwrap()
    };
    let pre_k2_marker = mock_tmp.path().join("preup_k2_ok");
    let pre_k2 = run_preupgrade_supervisor(
        "kakapo",
        &format!("touch {}", tmux::shell_quote(&pre_k2_marker.display().to_string())),
    );
    assert!(
        pre_k2.status.success() && pre_k2_marker.exists(),
        "pre-upgrade queued job on legacy kakapo must succeed: stderr={}",
        String::from_utf8_lossy(&pre_k2.stderr)
    );
    let pre_m2_marker = mock_tmp.path().join("preup_m2_no");
    let pre_m2 = run_preupgrade_supervisor(
        "maxq",
        &format!("touch {}", tmux::shell_quote(&pre_m2_marker.display().to_string())),
    );
    assert!(
        !pre_m2.status.success() && !pre_m2_marker.exists(),
        "pre-upgrade queued job on required maxq must fail closed at C2 without worker binary"
    );
    assert_eq!(query_resource_entry(&ws, &mut conn, "maxq").held_slots, 0);

    // 4. Verify `~/` expansion in `peerswarm_bin` works identically for SSH probe & unit startup (NIT 2)!
    let home_bin_dir = mock_home.join(".local/bin");
    std::fs::create_dir_all(&home_bin_dir).unwrap();
    std::os::unix::fs::symlink(&bin, home_bin_dir.join("peerswarm")).unwrap();
    let cfg_tilde = format!(
        "{}\n",
        std::fs::read_to_string(&cfg_path)
            .unwrap()
            .replace(
                "host = \"maxq\"\nrole = \"quant-and-cpu-gate\"\nworker_compat = \"required\"",
                "host = \"maxq\"\nrole = \"quant-and-cpu-gate\"\nworker_compat = \"required\"\npeerswarm_bin = \"~/.local/bin/peerswarm\""
            )
    );
    std::fs::write(&cfg_path, cfg_tilde).unwrap();
    let tilde_marker = mock_tmp.path().join("tilde_bin_ok");
    let tilde_out = Command::new(&bin)
        .env("PATH", &no_ps_path)
        .env("HOME", &mock_home)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "tilde-bin-ok",
            "--peer",
            "agy",
            "--host",
            "maxq",
            "--locks",
            "maxq",
            "--workdir",
            remote_wd.to_str().unwrap(),
            "--",
            "touch",
            tilde_marker.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        tilde_out.status.success(),
        "~/ peerswarm_bin should expand cleanly: stderr={}",
        String::from_utf8_lossy(&tilde_out.stderr)
    );
    wait_for_file(&tilde_marker, 10);
    let _ = std::fs::set_permissions(&mock_home, std::fs::Permissions::from_mode(0o755));
}

#[test]
fn test_council_36_review267_i2_unit_startup_fail_closed_direct_and_locked() {
    use peerswarm::jobs;
    use std::os::unix::fs::PermissionsExt;

    let bin = bin_path();
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();

    let mock_tmp = tempfile::tempdir().unwrap();
    let mock_home = mock_tmp.path().join("isolated-home");
    std::fs::create_dir_all(&mock_home).unwrap();
    let (mock_bin, _) = setup_real_exec_mock_ssh(mock_tmp.path());
    let clean_path = format!("{}:/usr/bin:/bin", mock_bin.display());
    let work_dir = mock_tmp.path().join("remote-wd");
    std::fs::create_dir_all(&work_dir).unwrap();

    // Test EVERY Review #267 I2 failure mode on the REAL generated unit command (both locked
    // `remote_supervised` AND direct `remote_direct`)!
    // Each case swaps `$mock_bin/peerswarm` AFTER coordinator pre-checks pass (by letting plain
    // `worker-compat` succeed once and writing the adversarial replacement onto `$mock_bin/peerswarm`,
    // or switching behavior on `--verify-protocol` — for the 0-byte file and missing-binary cases we
    // literally replace/unlink `$mock_bin/peerswarm` right before the unit runs!).
    let ok_tok = peerswarm::worker_compat::expected_verify_ok_line(
        peerswarm::worker_compat::REMOTE_PROTOCOL_VERSION,
        peerswarm::worker_compat::REQUIRED_WORKER_FEATURES,
    );

    enum SwapTarget<'a> {
        ZeroByteFile,
        MissingBinary,
        Script(&'a str),
    }

    let cases: Vec<(&str, SwapTarget<'_>, i32)> = vec![
        ("zero-byte-exec", SwapTarget::ZeroByteFile, 78),
        ("missing-binary", SwapTarget::MissingBinary, 127),
        ("exit0-silent", SwapTarget::Script("#!/usr/bin/env bash\nexit 0\n"), 78),
        ("exit0-wrong", SwapTarget::Script("#!/usr/bin/env bash\necho ok\nexit 0\n"), 78),
        (
            "exit0-extra-line",
            SwapTarget::Script("EXTRA_LINE"),
            78,
        ),
        (
            "exit0-extra-newline",
            SwapTarget::Script("EXTRA_NEWLINE"),
            78,
        ),
        ("crash-sigkill", SwapTarget::Script("#!/usr/bin/env bash\nkill -9 $$\n"), 78),
        ("hang-timeout", SwapTarget::Script("#!/usr/bin/env bash\nsleep 60\n"), 78),
    ];

    for (label, target, expected_rc) in cases {
        for is_locked in [true, false] {
            // Keep the 10-second hang test to 1 locked + 1 direct? Wait: running 1 locked + 1 direct
            // sequentially takes 20s (still well under the 36s parallel integration suite wall time!).
            let mode_name = if is_locked { "locked" } else { "direct" };
            let payload_marker = mock_tmp.path().join(format!("payload-{label}-{mode_name}"));
            let _ = std::fs::remove_file(&payload_marker);
            let count_file = mock_tmp.path().join(format!("c-count-{label}-{mode_name}"));
            let _ = std::fs::remove_file(&count_file);
            // Locked jobs run C1 + C2 (2 plain calls) before unit startup; direct jobs run C1 (1 plain call).
            let swap_after_n = if is_locked { 2 } else { 1 };

            let target_file = mock_tmp.path().join(format!("target-{label}-{mode_name}"));
            let mut unlink_instead = false;
            match &target {
                SwapTarget::ZeroByteFile => {
                    std::fs::write(&target_file, b"").unwrap();
                    std::fs::set_permissions(&target_file, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
                SwapTarget::MissingBinary => {
                    unlink_instead = true;
                }
                SwapTarget::Script(body) => {
                    let content = if *body == "EXTRA_LINE" {
                        format!("#!/usr/bin/env bash\nprintf '%s\\nextra\\n' {}\nexit 0\n", tmux::shell_quote(&ok_tok))
                    } else if *body == "EXTRA_NEWLINE" {
                        format!("#!/usr/bin/env bash\nprintf '%s\\n\\n' {}\nexit 0\n", tmux::shell_quote(&ok_tok))
                    } else {
                        (*body).to_string()
                    };
                    std::fs::write(&target_file, content).unwrap();
                    std::fs::set_permissions(&target_file, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
            }

            let ps_path = mock_bin.join("peerswarm");
            let _ = std::fs::remove_file(&ps_path);
            let swap_action = if unlink_instead {
                format!("rm -f {}", tmux::shell_quote(&ps_path.display().to_string()))
            } else {
                format!(
                    "mv -f {} {}",
                    tmux::shell_quote(&target_file.display().to_string()),
                    tmux::shell_quote(&ps_path.display().to_string())
                )
            };
            std::fs::write(
                &ps_path,
                format!(
                    r#"#!/usr/bin/env bash
set -euo pipefail
REAL_BIN={real_bin}
CNT_FILE={cnt_file}
if [ "${{1:-}}" = "worker-compat" ]; then
    N=0
    [ -f "$CNT_FILE" ] && N="$(cat "$CNT_FILE")"
    N=$((N + 1))
    printf '%s' "$N" > "$CNT_FILE"
    "$REAL_BIN" "$@"
    RC=$?
    if [ "$N" -ge {swap_after_n} ]; then
        {swap_action}
    fi
    exit "$RC"
fi
exec "$REAL_BIN" "$@"
"#,
                    real_bin = tmux::shell_quote(&bin.display().to_string()),
                    cnt_file = tmux::shell_quote(&count_file.display().to_string()),
                    swap_after_n = swap_after_n,
                    swap_action = swap_action,
                ),
            )
            .unwrap();
            std::fs::set_permissions(&ps_path, std::fs::Permissions::from_mode(0o755)).unwrap();

            let mut cmd = Command::new(&bin);
            cmd.env("PATH", &clean_path).env("HOME", &mock_home).args([
                "--root",
                root.to_str().unwrap(),
                "--json",
                "job",
                "run",
                "--name",
                &format!("i2-{label}-{mode_name}"),
                "--peer",
                "agy",
                "--host",
                "seed-a",
                "--workdir",
                work_dir.to_str().unwrap(),
            ]);
            if is_locked {
                cmd.args(["--locks", "seed-a"]);
            }
            cmd.args(["--", "touch", payload_marker.to_str().unwrap()]);

            let out = cmd.output().unwrap();
            if is_locked {
                assert!(
                    out.status.success(),
                    "i2 {label}/{mode_name}: expected enqueue ok then startup failure, stderr={}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let rec: peerswarm::models::JobRecord = serde_json::from_slice(&out.stdout).unwrap();
                let dl = Instant::now() + Duration::from_secs(20);
                loop {
                    let cur = jobs::get_job(&conn, rec.id).unwrap();
                    if matches!(cur.status.as_str(), "failed" | "succeeded" | "stopped") {
                        assert_eq!(
                            cur.status, "failed",
                            "i2 {label}/{mode_name} must fail (got {cur:?})"
                        );
                        assert_eq!(
                            cur.exit_code,
                            Some(expected_rc as i64),
                            "i2 {label}/{mode_name} exit code mismatch: {cur:?}"
                        );
                        break;
                    }
                    assert!(Instant::now() < dl, "i2 {label}/{mode_name} timed out");
                    thread::sleep(Duration::from_millis(50));
                }
                let rel_dl = Instant::now() + Duration::from_secs(10);
                while query_resource_entry(&ws, &mut conn, "seed-a").held_slots != 0 {
                    assert!(Instant::now() < rel_dl, "i2 {label}/{mode_name} leaked lease");
                    thread::sleep(Duration::from_millis(50));
                }
            } else {
                // Direct job via real-exec mock systemd-run runs synchronously in mock ssh:
                // ssh returns non-zero (78 or 127), so `job run` fails closed with clear error
                // AND marks the DB row failed!
                assert!(
                    !out.status.success(),
                    "i2 {label}/direct must fail closed! stdout={} stderr={}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            assert!(
                !payload_marker.exists(),
                "CRITICAL (I2): payload MUST NOT execute for {label}/{mode_name}!"
            );
        }
    }
}

#[test]
fn test_council_36_review267_i3_i4_ssh_bounds_pgid_cleanup_and_second_check() {
    use peerswarm::{jobs, resource};
    use std::os::unix::fs::PermissionsExt;

    let bin = bin_path();
    let (_tmp, root) = setup_temp_repo();
    let ws = Workspace::discover(Some(&root)).unwrap();
    state::init_workspace(&ws, true).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();

    // =========================================================================
    // PART A (I3): Timeout, normal-exit grandchild pipe-holder, endless output,
    //              >8 KiB stderr, and ZERO leftover child processes!
    // =========================================================================
    let i3_dir = tempfile::tempdir().unwrap();
    let i3_bin = i3_dir.path().join("bin");
    std::fs::create_dir_all(&i3_bin).unwrap();
    // Mock `systemctl` so local test runs use setsid fallback without touching host systemd
    let i3_sc = i3_bin.join("systemctl");
    std::fs::write(
        &i3_sc,
        "#!/usr/bin/env bash\nif [ \"${1:-}\" = \"--user\" ] && [ \"${2:-}\" = \"is-system-running\" ]; then echo offline; exit 1; fi\nexit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&i3_sc, std::fs::Permissions::from_mode(0o755)).unwrap();
    let i3_ssh = i3_bin.join("ssh");
    let mode_file = i3_dir.path().join("ssh_mode");
    let child_pid_file = i3_dir.path().join("grandchild.pid");
    let probe_started = i3_dir.path().join("probe_started");

    std::fs::write(
        &i3_ssh,
        format!(
            r#"#!/usr/bin/env bash
set -uo pipefail
MODE="$(cat {mode_file} 2>/dev/null || echo ok)"
PID_FILE={pid_file}
STARTED={started}
touch "$STARTED"
case "$MODE" in
    timeout_pipe_holder)
        sleep 30 &
        echo $! > "$PID_FILE"
        sleep 30
        ;;
    normal_exit_pipe_holder)
        sleep 30 &
        echo $! > "$PID_FILE"
        echo '{{"remote_protocol_version":2,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.2.0","git_sha":"v2"}}'
        exit 0
        ;;
    endless_stdout)
        yes AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA &
        echo $! > "$PID_FILE"
        wait
        ;;
    oversized_stderr)
        python3 -c 'import sys; sys.stderr.write("E"*9000); sys.stderr.flush()'
        exit 0
        ;;
    hang_for_stop)
        sleep 30 &
        echo $! > "$PID_FILE"
        sleep 30
        ;;
    ok)
        echo '{{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"ok"}}'
        exit 0
        ;;
esac
"#,
            mode_file = tmux::shell_quote(&mode_file.display().to_string()),
            pid_file = tmux::shell_quote(&child_pid_file.display().to_string()),
            started = tmux::shell_quote(&probe_started.display().to_string()),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&i3_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Helper: run a tiny subcommand in child process with custom PATH so we don't mutate global PATH
    // across parallel Rust tests! For direct `probe_remote_worker_compat` with short 1s timeout,
    // verify via `run_ssh_bounded_strict_capped` semantics indirectly via `job run` OR wait:
    // we can run `job run` (10s timeout for timeout_pipe_holder, <1s for normal_exit_pipe_holder,
    // endless_stdout, oversized_stderr, and stop-during-C2!).
    let i3_path = format!("{}:/usr/bin:/bin", i3_bin.display());
    let assert_pid_dead = |pid_path: &Path, label: &str| {
        if let Ok(txt) = std::fs::read_to_string(pid_path) {
            if let Ok(pid) = txt.trim().parse::<i32>() {
                let dl = Instant::now() + Duration::from_secs(2);
                loop {
                    let alive = unsafe { libc::kill(pid, 0) == 0 };
                    if !alive {
                        break;
                    }
                    assert!(
                        Instant::now() < dl,
                        "I3 LEAK ({label}): grandchild pid {pid} still alive after ssh probe ended!"
                    );
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
    };

    // A1. Normal exit with background child holding stdout/stderr open for 30s -> must return < 3s,
    //     parse/reject the protocol-v2 reply from C1, AND kill the background child!
    let _ = std::fs::remove_file(&child_pid_file);
    std::fs::write(&mode_file, "normal_exit_pipe_holder").unwrap();
    let t0 = Instant::now();
    let out_norm = Command::new(&bin)
        .env("PATH", &i3_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "i3-norm-pipe",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--",
            "echo",
            "HI",
        ])
        .output()
        .unwrap();
    assert!(!out_norm.status.success());
    assert!(
        String::from_utf8_lossy(&out_norm.stderr).contains("expected 1, got 2"),
        "I3 A1: expected C1 protocol mismatch reply, got: {}",
        String::from_utf8_lossy(&out_norm.stderr)
    );
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "I3: normal exit with pipe-holding child took {:?} (must not hang for 30s!)",
        t0.elapsed()
    );
    assert_pid_dead(&child_pid_file, "normal_exit_pipe_holder");

    // A2. Endless stdout (`yes`) -> fails closed in < 3s (does NOT wait 10s!) + child dead!
    let _ = std::fs::remove_file(&child_pid_file);
    std::fs::write(&mode_file, "endless_stdout").unwrap();
    let t1 = Instant::now();
    let out_yes = Command::new(&bin)
        .env("PATH", &i3_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "i3-endless",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--",
            "echo",
            "NO",
        ])
        .output()
        .unwrap();
    assert!(!out_yes.status.success());
    assert!(
        t1.elapsed() < Duration::from_secs(4),
        "I3: endless stdout must abort immediately, took {:?}",
        t1.elapsed()
    );
    assert!(
        String::from_utf8_lossy(&out_yes.stderr).contains("oversized reply on stdout"),
        "expected stdout oversized error, got: {}",
        String::from_utf8_lossy(&out_yes.stderr)
    );
    assert_pid_dead(&child_pid_file, "endless_stdout");

    // A3. Oversized stderr (> 8 KiB) -> fails closed immediately!
    std::fs::write(&mode_file, "oversized_stderr").unwrap();
    let out_err = Command::new(&bin)
        .env("PATH", &i3_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "i3-big-stderr",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--",
            "echo",
            "NO",
        ])
        .output()
        .unwrap();
    assert!(!out_err.status.success());
    assert!(
        String::from_utf8_lossy(&out_err.stderr).contains("oversized reply on stderr"),
        "expected stderr oversized error, got: {}",
        String::from_utf8_lossy(&out_err.stderr)
    );

    // A4. Timeout with background child holding pipes for 30s -> returns after ~10s (NOT 30s!) + child dead!
    let _ = std::fs::remove_file(&child_pid_file);
    std::fs::write(&mode_file, "timeout_pipe_holder").unwrap();
    let t_to = Instant::now();
    let out_to = Command::new(&bin)
        .env("PATH", &i3_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "run",
            "--name",
            "i3-timeout-pipe",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--",
            "echo",
            "NO",
        ])
        .output()
        .unwrap();
    assert!(!out_to.status.success());
    assert!(
        t_to.elapsed() < Duration::from_secs(14),
        "I3: timeout with pipe-holding child took {:?} (expected ~10s, not 30s!)",
        t_to.elapsed()
    );
    assert!(
        String::from_utf8_lossy(&out_to.stderr).contains("timed out"),
        "expected timeout error, got: {}",
        String::from_utf8_lossy(&out_to.stderr)
    );
    assert_pid_dead(&child_pid_file, "timeout_pipe_holder");

    // A5. `job stop` (SIGTERM) during C2 (second check hanging while holding lease):
    //     Must interrupt promptly (< 4s, NOT waiting 10s/30s), kill ssh grandchild, and release lease!
    let _ = std::fs::remove_file(&child_pid_file);
    let _ = std::fs::remove_file(&probe_started);
    std::fs::write(&mode_file, "ok").unwrap();
    let h_stop = resource::acquire_ticket(
        &ws,
        &mut conn,
        &["seed-a".to_string()],
        true,
        false,
        10,
        None,
        false,
        10,
        "blocker",
        "test-hold",
    )
    .unwrap()
    .expect("expected immediate ticket grant")
    .ticket_seq;
    let out_c2_stop = Command::new(&bin)
        .env("PATH", &i3_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "i3-stop-during-c2",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--",
            "echo",
            "NEVER",
        ])
        .output()
        .unwrap();
    assert!(out_c2_stop.status.success());
    let rec_stop: peerswarm::models::JobRecord = serde_json::from_slice(&out_c2_stop.stdout).unwrap();
    let q_dl = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").queued.is_empty() {
        assert!(Instant::now() < q_dl);
        thread::sleep(Duration::from_millis(50));
    }
    let _ = std::fs::remove_file(&probe_started);
    std::fs::write(&mode_file, "hang_for_stop").unwrap();
    resource::release_ticket(&mut conn, h_stop).unwrap();
    wait_for_file(&probe_started, 10);
    // Give grandchild a moment to write its PID, then stop the job!
    wait_for_file(&child_pid_file, 5);
    let t_stop = Instant::now();
    let stop_out = Command::new(&bin)
        .env("PATH", &i3_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "job",
            "stop",
            &rec_stop.id.to_string(),
        ])
        .output()
        .unwrap();
    assert!(
        stop_out.status.success(),
        "job stop during C2 failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );
    let rel_dl = Instant::now() + Duration::from_secs(5);
    while query_resource_entry(&ws, &mut conn, "seed-a").held_slots != 0 {
        assert!(
            Instant::now() < rel_dl,
            "I3: lease not released promptly after job stop during C2 (elapsed {:?})",
            t_stop.elapsed()
        );
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        t_stop.elapsed() < Duration::from_secs(5),
        "I3: stop during C2 must not wait for 10s probe timeout (took {:?})",
        t_stop.elapsed()
    );
    assert_eq!(jobs::get_job(&conn, rec_stop.id).unwrap().status, "stopped");
    assert_pid_dead(&child_pid_file, "hang_for_stop");

    // =========================================================================
    // PART B (I4): Second check (`exec_remote_supervised`) tested directly!
    //              B1: plain locked job (passes C1, flips incompatible before C2)
    //              B2: locked job WITH `--sync` (verifies exact worker leftovers!)
    // =========================================================================
    let (mock_dir, mock_path) = setup_mock_ssh(&root, &bin, "seed-a");
    let _ = std::fs::remove_file(mock_dir.join("compat_calls.log"));
    let _ = std::fs::remove_file(mock_dir.join("ssh_calls.log"));

    let h_c2 = resource::acquire_ticket(
        &ws,
        &mut conn,
        &["seed-a".to_string()],
        true,
        false,
        10,
        None,
        false,
        10,
        "blocker",
        "test-hold",
    )
    .unwrap()
    .expect("expected immediate ticket grant")
    .ticket_seq;
    let c2_out = Command::new(&bin)
        .env("PATH", &mock_path)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "i4-c2-plain",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--",
            "echo",
            "C2_MUST_BLOCK",
        ])
        .output()
        .unwrap();
    assert!(c2_out.status.success());
    let rec_c2: peerswarm::models::JobRecord = serde_json::from_slice(&c2_out.stdout).unwrap();
    let q_dl2 = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").queued.is_empty() {
        assert!(Instant::now() < q_dl2);
        thread::sleep(Duration::from_millis(50));
    }
    // Flip mock worker to incompatible protocol v2 BEFORE releasing lock!
    std::fs::write(
        mock_dir.join("worker_compat_json"),
        r#"{"remote_protocol_version":2,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.2.0","git_sha":"v2"}"#,
    )
    .unwrap();
    resource::release_ticket(&mut conn, h_c2).unwrap();

    let c2_dl = Instant::now() + Duration::from_secs(10);
    loop {
        let cur = jobs::get_job(&conn, rec_c2.id).unwrap();
        if matches!(cur.status.as_str(), "failed" | "succeeded" | "stopped") {
            assert_eq!(cur.status, "failed", "I4: C2 must fail the job");
            assert_eq!(cur.exit_code, Some(1));
            break;
        }
        assert!(Instant::now() < c2_dl, "I4: timed out waiting for C2 refusal");
        thread::sleep(Duration::from_millis(50));
    }
    // Assert EXACTLY 2 compat calls (C1 + C2), ZERO layout/claim/unit SSH calls, ZERO fencing, lease released!
    let compat_calls = std::fs::read_to_string(mock_dir.join("compat_calls.log")).unwrap_or_default();
    assert_eq!(
        compat_calls.lines().count(),
        2,
        "I4: expected EXACTLY 2 compat calls (C1 + C2), got:\n{compat_calls}"
    );
    assert!(
        !mock_dir.join("ssh_calls.log").exists(),
        "I4: C2 failure must happen BEFORE layout probe, claim, fencing, or remote unit launch!"
    );
    let rel_c2_dl = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").held_slots != 0 {
        assert!(Instant::now() < rel_c2_dl, "I4: lease not released after C2 failure");
        thread::sleep(Duration::from_millis(50));
    }
    let active_tix: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resource_tickets WHERE state IN ('queued','granted','active')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(active_tix, 0, "I4: ticket and allocation must be completely released");

    // B2 (I4 with `--sync`): real-exec mock SSH syncing into a remote repo, then flipping worker
    //     incompatible while queued behind a lock -> C2 catches it; verify ZERO layout/claim/unit
    //     and that the ONLY worker-side artifact left is the synced worktree `j<id>`!
    let sync_tmp = tempfile::tempdir().unwrap();
    let sync_home = sync_tmp.path().join("home");
    std::fs::create_dir_all(&sync_home).unwrap();
    let remote_repo = sync_tmp.path().join("remote-repo");
    assert!(Command::new("git")
        .args(["clone", root.to_str().unwrap(), remote_repo.to_str().unwrap()])
        .status()
        .unwrap()
        .success());
    let (sync_mock_bin, _) = setup_real_exec_mock_ssh(sync_tmp.path());
    let sync_path = format!("{}:/usr/bin:/bin", sync_mock_bin.display());
    let sync_flip = sync_tmp.path().join("flip_v2");
    let sync_ps = sync_mock_bin.join("peerswarm");
    let _ = std::fs::remove_file(&sync_ps);
    std::fs::write(
        &sync_ps,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
if [ "${{1:-}}" = "worker-compat" ] && [ -f {flip} ]; then
    echo '{{"remote_protocol_version":2,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.2.0","git_sha":"v2"}}'
    exit 0
fi
exec {real_bin} "$@"
"#,
            flip = tmux::shell_quote(&sync_flip.display().to_string()),
            real_bin = tmux::shell_quote(&bin.display().to_string()),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&sync_ps, std::fs::Permissions::from_mode(0o755)).unwrap();

    let h_sync = resource::acquire_ticket(
        &ws,
        &mut conn,
        &["seed-a".to_string()],
        true,
        false,
        10,
        None,
        false,
        10,
        "blocker",
        "test-hold",
    )
    .unwrap()
    .expect("expected immediate ticket grant")
    .ticket_seq;
    let sync_out = Command::new(&bin)
        .env("PATH", &sync_path)
        .env("HOME", &sync_home)
        .env("PEERSWARM_REMOTE_REPO", &remote_repo)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--json",
            "job",
            "run",
            "--name",
            "i4-c2-sync",
            "--peer",
            "agy",
            "--host",
            "seed-a",
            "--locks",
            "seed-a",
            "--sync",
            "--workdir",
            root.to_str().unwrap(),
            "--",
            "echo",
            "SYNC_C2_MUST_NOT_RUN",
        ])
        .output()
        .unwrap();
    assert!(
        sync_out.status.success(),
        "I4 --sync enqueue failed: {}",
        String::from_utf8_lossy(&sync_out.stderr)
    );
    let rec_sync: peerswarm::models::JobRecord = serde_json::from_slice(&sync_out.stdout).unwrap();
    let q_dl3 = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").queued.is_empty() {
        assert!(Instant::now() < q_dl3);
        thread::sleep(Duration::from_millis(50));
    }
    // Flip worker to incompatible v2 AFTER `--sync` already ran, BEFORE releasing lock!
    std::fs::write(&sync_flip, "1").unwrap();
    resource::release_ticket(&mut conn, h_sync).unwrap();
    let sync_dl = Instant::now() + Duration::from_secs(10);
    loop {
        let cur = jobs::get_job(&conn, rec_sync.id).unwrap();
        if matches!(cur.status.as_str(), "failed" | "succeeded" | "stopped") {
            assert_eq!(cur.status, "failed", "I4 --sync: C2 must fail the job");
            assert_eq!(cur.exit_code, Some(1));
            break;
        }
        assert!(Instant::now() < sync_dl, "I4 --sync timed out");
        thread::sleep(Duration::from_millis(50));
    }
    let rel_c2_dl = Instant::now() + Duration::from_secs(10);
    while query_resource_entry(&ws, &mut conn, "seed-a").held_slots != 0 {
        assert!(Instant::now() < rel_c2_dl, "I4: lease not released after C2 failure");
        thread::sleep(Duration::from_millis(50));
    }
    // Exact inventory of what `--sync` + C2 failure left behind on the worker:
    // 1. Synced worktree `j<id>` exists (created before queuing).
    // 2. ZERO `systemd-run` invocations, ZERO `.claim` dir, ZERO remote `.log`/`.exit` files!
    let synced_wt = remote_repo.join(format!(
        "peerswarm.state/peers/agy/tasks/i4-c2-sync/j{}",
        rec_sync.id
    ));
    assert!(
        synced_wt.is_dir(),
        "expected synced worktree {} to exist",
        synced_wt.display()
    );
    assert!(
        !sync_tmp.path().join("systemd_run.log").exists(),
        "I4 --sync: C2 failure must NOT invoke systemd-run on worker"
    );
    let units_dir = remote_repo.join("peerswarm.state/work/data/remote-units");
    let leftover_unit_entries: Vec<String> = std::fs::read_dir(&units_dir)
        .ok()
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    assert!(
        leftover_unit_entries.is_empty(),
        "I4 --sync: C2 failure must leave ZERO remote unit/claim/log/exit files, found: {leftover_unit_entries:?}"
    );
}
