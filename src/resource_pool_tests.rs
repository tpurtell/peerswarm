//! Phase 2 (#1285) Unified Count-Based Resource Pool Allocator Verification Matrix.
//!
//! Covers all 8 mandatory PeerSwarm verification suites from RFC #1285 R2-Final §4 plus
//! Claude #42442 Note 1 (`v30_migrated_at` queued-waiter guard) and Codex #42445 (SQLite
//! `BEFORE INSERT` pool-mode triggers).

use super::*;
use crate::db::{get_meta, open_workspace_db, set_meta};
use std::collections::{BTreeMap, HashMap, HashSet};
use tempfile::TempDir;

const LEGACY_CLUSTER_TOML: &str = r#"
[project]
name = "pool1285-legacy"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "moa", "kakapo", "cassowary", "kakapo-gpu", "cassowary-gpu", "maxq", "build", "export-mem", "cpu-gate"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.sparks]
capacity = 1
hosts = ["ostrich", "dodo", "emu", "kiwi", "rhea", "moa"]

[resources.definitions.gpu0]
capacity = 1
gc_reserve = false

[resources.definitions.gpu1]
capacity = 1
gc_reserve = false

[resources.definitions.rhea]
capacity = 1
ssh_host = "rhea"

[resources.definitions.moa]
capacity = 1
ssh_host = "moa"

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"
gc_reserve = false

[resources.definitions.cassowary-gpu]
capacity = 1
ssh_host = "cassowary"
gc_reserve = false

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"
gc_reserve = false

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1

[resources.definitions.cpu-gate]
capacity = 3

[[remote_hosts]]
host = "maxq"
role = "quant-and-cpu-gate"

[[remote_hosts]]
host = "ostrich"
role = "spark-rank-0"

[[remote_hosts]]
host = "dodo"
role = "spark-rank-1"

[[remote_hosts]]
host = "emu"
role = "spark-rank-2"

[[remote_hosts]]
host = "kiwi"
role = "spark-rank-3"

[[remote_hosts]]
host = "rhea"
role = "spark-rank-4"

[[remote_hosts]]
host = "moa"
role = "spark-rank-5"
"#;

const POOL_CLUSTER_TOML: &str = r#"
[project]
name = "pool1285-pools"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu0", "gpu1", "ostrich", "dodo", "emu", "kiwi", "rhea", "moa", "kakapo", "cassowary", "kakapo-gpu", "cassowary-gpu", "maxq", "build", "export-mem", "cpu-gate"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.gpu0]
capacity = 1
gc_reserve = false
device_id = "0"
fail_closed_teardown = true

[resources.definitions.gpu1]
capacity = 1
gc_reserve = false
device_id = "1"
fail_closed_teardown = true

[resources.definitions.ostrich]
capacity = 1
ssh_host = "ostrich"
fail_closed_teardown = true

[resources.definitions.dodo]
capacity = 1
ssh_host = "dodo"
fail_closed_teardown = true

[resources.definitions.emu]
capacity = 1
ssh_host = "emu"
fail_closed_teardown = true

[resources.definitions.kiwi]
capacity = 1
ssh_host = "kiwi"
fail_closed_teardown = true

[resources.definitions.rhea]
capacity = 1
ssh_host = "rhea"
fail_closed_teardown = true

[resources.definitions.moa]
capacity = 1
ssh_host = "moa"
fail_closed_teardown = true

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"
fail_closed_teardown = false

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"
fail_closed_teardown = false

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"
gc_reserve = false
fail_closed_teardown = true

[resources.definitions.cassowary-gpu]
capacity = 1
ssh_host = "cassowary"
gc_reserve = false
fail_closed_teardown = true

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"
gc_reserve = false

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1

[resources.definitions.cpu-gate]
capacity = 3

[resources.pools.gpu]
allocatable = true
members = ["gpu0", "gpu1"]
export_env = "PEERSWARM_GPU_DEVICES"
export_locks_env = "PEERSWARM_GPU_LOCKS"

[resources.pools.sparks]
allocatable = true
members = ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich"]
export_env = "PEERSWARM_SPARK_HOSTS"
exclusive_members = true
legacy_bare_members = ["ostrich", "dodo", "emu", "kiwi"]

[[remote_hosts]]
host = "maxq"
role = "quant-and-cpu-gate"

[[remote_hosts]]
host = "ostrich"
role = "spark-rank-0"

[[remote_hosts]]
host = "dodo"
role = "spark-rank-1"

[[remote_hosts]]
host = "emu"
role = "spark-rank-2"

[[remote_hosts]]
host = "kiwi"
role = "spark-rank-3"

[[remote_hosts]]
host = "rhea"
role = "spark-rank-4"

[[remote_hosts]]
host = "moa"
role = "spark-rank-5"
"#;

const ROCE_8SPARK_TOML: &str = r#"
[project]
name = "pool1285-roce8"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu0", "gpu1", "ostrich", "dodo", "emu", "kiwi", "rhea", "moa", "cassowary", "kakapo", "cassowary-gpu", "kakapo-gpu", "build", "export-mem"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.gpu0]
capacity = 1
device_id = "0"
fail_closed_teardown = true

[resources.definitions.gpu1]
capacity = 1
device_id = "1"
fail_closed_teardown = true

[resources.definitions.ostrich]
capacity = 1
ssh_host = "ostrich"
fail_closed_teardown = true

[resources.definitions.dodo]
capacity = 1
ssh_host = "dodo"
fail_closed_teardown = true

[resources.definitions.emu]
capacity = 1
ssh_host = "emu"
fail_closed_teardown = true

[resources.definitions.kiwi]
capacity = 1
ssh_host = "kiwi"
fail_closed_teardown = true

[resources.definitions.rhea]
capacity = 1
ssh_host = "rhea"
fail_closed_teardown = true

[resources.definitions.moa]
capacity = 1
ssh_host = "moa"
fail_closed_teardown = true

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"
fail_closed_teardown = false

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"
fail_closed_teardown = false

[resources.definitions.cassowary-gpu]
capacity = 1
ssh_host = "cassowary"
fail_closed_teardown = true

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"
fail_closed_teardown = true

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1

[resources.pools.gpu]
allocatable = true
members = ["gpu0", "gpu1"]
export_env = "PEERSWARM_GPU_DEVICES"
export_locks_env = "PEERSWARM_GPU_LOCKS"

[resources.pools.sparks]
allocatable = true
members = ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich", "cassowary", "kakapo"]
export_env = "PEERSWARM_SPARK_HOSTS"
exclusive_members = true
member_companions = { kakapo = ["kakapo-gpu"], cassowary = ["cassowary-gpu"] }
legacy_bare_members = ["ostrich", "dodo", "emu", "kiwi"]
"#;

fn setup_ws(toml_body: &str, enable_pools: bool) -> (TempDir, Workspace, Connection) {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), toml_body).unwrap();
    let ws = Workspace::load_from_root(repo).unwrap();
    let mut conn = open_workspace_db(&ws).unwrap();
    if enable_pools {
        pool_mode_enable(&ws, &mut conn, &[], "test").unwrap();
    }
    (tmp, ws, conn)
}

/// RAII helper spawning a live non-ancestor process (`sleep 60`) so single-process tests can
/// represent independent sibling lease holders without triggering same-PID nesting checks.
struct LiveSibling {
    child: std::process::Child,
    pid: i64,
    ticks: i64,
}

impl LiveSibling {
    fn spawn() -> Self {
        let child = Command::new("sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sleep sibling");
        let pid = child.id() as i64;
        let ticks = crate::proc_util::read_proc_stat(pid)
            .map(|s| s.start_ticks)
            .expect("read sibling /proc/<pid>/stat");
        Self { child, pid, ticks }
    }
}

impl Drop for LiveSibling {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn reassign_ticket_to_sibling(conn: &Connection, seq: i64, sib: &LiveSibling) {
    conn.execute(
        "UPDATE resource_tickets SET pid = ?1, pid_start_ticks = ?2 WHERE seq = ?3",
        params![sib.pid, sib.ticks, seq],
    )
    .unwrap();
}

fn make_pool_ticket(
    seq: i64,
    resources: &[&str],
    state: &str,
    pid: i64,
    ticks: i64,
    max_run_secs: Option<i64>,
    release_by_epoch: Option<f64>,
    fenced_job_id: Option<i64>,
    fence_reason: Option<&str>,
) -> ResourceTicket {
    ResourceTicket {
        seq,
        no_backfill: false,
        resources: resources.iter().map(|s| (*s).to_string()).collect(),
        granted_resources: None,
        exclusive: false,
        is_gate: false,
        state: state.to_string(),
        pid,
        pid_start_ticks: ticks,
        owner: "agy".to_string(),
        command: "test-cmd".to_string(),
        max_run_secs,
        stop_grace_secs: 80,
        release_by_epoch,
        backfilled_ahead_of: None,
        enclosing_gate_seq: None,
        fenced_job_id,
        fence_reason: fence_reason.map(str::to_string),
        pool_prefer: Vec::new(),
        pool_allow: BTreeMap::new(),
        pool_allow_corrupt_reason: None,
        job_id: None,
        task: None,
        branch: None,
        sha: None,
        created_at: "2026-12-25T12:00:00Z".to_string(),
        granted_at: (state == "held").then(|| "2026-12-25T12:00:00Z".to_string()),
        released_at: None,
    }
}

fn insert_alloc(
    allocs: &mut HashMap<i64, HashMap<String, Vec<i64>>>,
    seq: i64,
    res: &str,
    slots: Vec<i64>,
) {
    allocs
        .entry(seq)
        .or_default()
        .insert(res.to_string(), slots);
}

// =========================================================================
// Suite 1: Config invariants + Atomic gpu:N / sparks:N + mixed pin+count
//          grant + anti-collision picking + env export & ready-file JSON
// =========================================================================
#[test]
fn suite1_config_validation_atomic_pool_grants_and_anticollision_picking() {
    // 1a. Config validation rejects overlapping allocatable pools & companions.
    for (label, bad_toml, needle) in [
        (
            "overlapping-members",
            r#"
[project]
name = "bad"
master = "agy"
[peers.agy]
cli = "agy"
vendor = "google"
model = "neon"
[resources.definitions.gpu0]
capacity = 1
[resources.pools.a]
allocatable = true
members = ["gpu0"]
[resources.pools.b]
allocatable = true
members = ["gpu0"]
"#,
            "disjoint",
        ),
        (
            "overlapping-companion",
            r#"
[project]
name = "bad"
master = "agy"
[peers.agy]
cli = "agy"
vendor = "google"
model = "neon"
[resources.definitions.kakapo]
capacity = 3
[resources.definitions.kakapo-gpu]
capacity = 1
[resources.pools.a]
allocatable = true
members = ["kakapo"]
member_companions = { kakapo = ["kakapo-gpu"] }
[resources.pools.b]
allocatable = true
members = ["kakapo-gpu"]
"#,
            "disjoint",
        ),
        (
            "undefined-member",
            r#"
[project]
name = "bad"
master = "agy"
[peers.agy]
cli = "agy"
vendor = "google"
model = "neon"
[resources.definitions.gpu0]
capacity = 1
[resources.pools.gpu]
allocatable = true
members = ["gpu0", "gpu9"]
"#,
            "undefined member 'gpu9'",
        ),
        (
            "pool-collides-with-definition",
            r#"
[project]
name = "bad"
master = "agy"
[peers.agy]
cli = "agy"
vendor = "google"
model = "neon"
[resources.definitions.sparks]
capacity = 1
[resources.definitions.moa]
capacity = 1
[resources.pools.sparks]
allocatable = true
members = ["moa"]
"#,
            "collides with concrete",
        ),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(repo.join("peerswarm.toml"), bad_toml).unwrap();
        let err = Workspace::load_from_root(repo).unwrap_err().to_string();
        assert!(
            err.contains(needle),
            "{label}: expected error containing {needle:?}, got: {err}"
        );
    }

    let (_tmp, ws, mut conn) = setup_ws(POOL_CLUSTER_TOML, true);

    // 1b. Request parser rejections: N == 0, duplicate pool, bare gpu, --exclusive on <pool>:N,
    //     <pool>:N on remote --host, total > pool.members.len().
    assert!(ws.parse_resource_request(&["gpu:0".into()]).is_err());
    assert!(ws.parse_resource_request(&["gpu:1".into(), "gpu:1".into()]).is_err());
    assert!(ws.parse_resource_request(&["gpu".into()]).is_err());
    assert!(ws.parse_resource_request(&["ostrich".into(), "sparks:6".into()]).is_err());
    assert!(ws.parse_resource_request(&["sparks".into(), "sparks:1".into()]).is_err());
    assert!(
        acquire_ticket(&ws, &mut conn, &["gpu:1".into()], true, false, 0, None, false, 10, "agy", "bad-excl")
            .is_err(),
        "--exclusive on <pool>:N must be rejected"
    );
    assert!(
        validate_locks_for_remote_host(&ws, "maxq", &["gpu:1".into()]).is_err(),
        "<pool>:N on --host <remote> must be rejected"
    );

    // 1c. Atomic `gpu:1` + `sparks:2` grant -> picks `gpu0` and `moa,rhea` (`moa`-first order!),
    //     persists sorted concrete `granted_resources_json` AND `resource_allocations`, exports
    //     `PEERSWARM_GPU_DEVICES`, `PEERSWARM_GPU_LOCKS`, `PEERSWARM_SPARK_HOSTS` (and NEVER
    //     sets `CUDA_VISIBLE_DEVICES` or literal `"sparks"` on partial grant!).
    let g1 = acquire_ticket(
        &ws,
        &mut conn,
        &["gpu:1".into(), "sparks:2".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "pool-grant-1",
    )
    .unwrap()
    .expect("grant g1");
    assert_eq!(g1.granted_locks, vec!["gpu0", "rhea", "moa"]);
    assert_eq!(g1.pool_grants.get("gpu"), Some(&vec!["gpu0".to_string()]));
    assert_eq!(
        g1.pool_grants.get("sparks"),
        Some(&vec!["moa".to_string(), "rhea".to_string()])
    );
    assert_eq!(g1.env.get("PEERSWARM_GPU_DEVICES").map(String::as_str), Some("0"));
    assert_eq!(g1.env.get("PEERSWARM_GPU_LOCKS").map(String::as_str), Some("gpu0"));
    assert_eq!(
        g1.env.get("PEERSWARM_SPARK_HOSTS").map(String::as_str),
        Some("moa,rhea")
    );
    assert!(!g1.env.contains_key("CUDA_VISIBLE_DEVICES"));
    let held_export = locks_held_export_tokens(&ws, &g1.granted_locks, &g1.legacy_bare_aliases);
    assert!(!held_export.iter().any(|l| l == "sparks"));

    let persisted_granted: Option<String> = conn
        .query_row(
            "SELECT granted_resources_json FROM resource_tickets WHERE seq = ?1",
            params![g1.ticket_seq],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Vec<String>>(persisted_granted.as_deref().unwrap()).unwrap(),
        vec!["gpu0", "rhea", "moa"]
    );

    // Reassign g1 to an independent live sibling PID so g2 tests concurrent sibling allocation
    // rather than same-PID nesting!
    let sib1 = LiveSibling::spawn();
    reassign_ticket_to_sibling(&conn, g1.ticket_seq, &sib1);

    // 1d. Mixed `pin + count`: `ostrich,sparks:1` alongside `g1` -> gets `ostrich` + `kiwi`
    //     (next in `pool.members` order after `moa, rhea`), and `gpu:1` gets `gpu1`!
    let g2 = acquire_ticket(
        &ws,
        &mut conn,
        &["gpu:1".into(), "ostrich".into(), "sparks:1".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "mixed-pin-count",
    )
    .unwrap()
    .expect("grant g2");
    assert_eq!(g2.pool_grants.get("gpu"), Some(&vec!["gpu1".to_string()]));
    assert_eq!(
        g2.pool_grants.get("sparks"),
        Some(&vec!["kiwi".to_string(), "ostrich".to_string()])
    );
    assert_eq!(g2.env.get("PEERSWARM_GPU_DEVICES").map(String::as_str), Some("1"));
    assert_eq!(
        g2.env.get("PEERSWARM_SPARK_HOSTS").map(String::as_str),
        Some("kiwi,ostrich")
    );

    // Verify `hold_locks` writes `granted_locks`, `pool_grants`, and `env` to `--ready-file` JSON!
    release_ticket(&mut conn, g1.ticket_seq).unwrap();
    release_ticket(&mut conn, g2.ticket_seq).unwrap();
    let ready_path = _tmp.path().join("pool-hold-ready.json");
    let ready_path_w = ready_path.clone();
    let hold_sig = std::sync::Arc::new(AtomicI32::new(0));
    let hold_sig_w = hold_sig.clone();
    let stopper = thread::spawn(move || {
        let dl = Instant::now() + Duration::from_secs(5);
        while !ready_path_w.is_file() {
            assert!(Instant::now() < dl, "ready_file never written");
            thread::sleep(Duration::from_millis(20));
        }
        hold_sig_w.store(libc::SIGTERM, Ordering::SeqCst);
    });
    let hold_rc = hold_locks_with_teardown(
        &ws,
        &mut conn,
        HoldOptions {
            locks: vec!["gpu:1".into(), "sparks:2".into()],
            pool: None,
            prefer: None,
            pool_allow: Vec::new(),
            fallback: Vec::new(),
            probe_ssh: false,
            exclusive: false,
            wait_secs: 5,
            wait_deadline: None,
            max_run_secs: None,
            stop_grace_secs: 5,
            is_gate: false,
            ready_file: Some(&ready_path),
            container: None,
            owner: "agy",
            task: Some("pool-hold-ready"),
            branch: None,
            sha: None,
            wait_fenced: false,
            allow_drained: false,
        },
        &hold_sig,
        Duration::from_secs(3),
        Duration::from_secs(3),
        |_ws, _conn, _ctx| Ok(()),
    )
    .unwrap();
    stopper.join().unwrap();
    assert_eq!(hold_rc, 128 + libc::SIGTERM);
    let ready_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&ready_path).unwrap()).unwrap();
    assert_eq!(ready_json["pool_grants"]["gpu"], serde_json::json!(["gpu0"]));
    assert_eq!(ready_json["pool_grants"]["sparks"], serde_json::json!(["moa", "rhea"]));
    assert_eq!(ready_json["granted_locks"], serde_json::json!(["gpu0", "rhea", "moa"]));
    assert_eq!(ready_json["locks_held"], serde_json::json!(["gpu0", "rhea", "moa"]));
    assert_eq!(ready_json["env"]["PEERSWARM_GPU_DEVICES"], "0");
    assert_eq!(ready_json["env"]["PEERSWARM_GPU_LOCKS"], "gpu0");
    assert_eq!(ready_json["env"]["PEERSWARM_SPARK_HOSTS"], "moa,rhea");
    assert!(ready_json["env"].get("CUDA_VISIBLE_DEVICES").is_none());

    // Also verify `hold_locks` `--ready-file` JSON for legacy bare `sparks` + `gpu:1`:
    // exports literal `"sparks"` in `locks_held` + concrete hosts in `PEERSWARM_SPARK_HOSTS` & `pool_grants`.
    let legacy_ready_path = _tmp.path().join("legacy-sparks-ready.json");
    let legacy_ready_w = legacy_ready_path.clone();
    let legacy_sig = std::sync::Arc::new(AtomicI32::new(0));
    let legacy_sig_w = legacy_sig.clone();
    let legacy_stopper = thread::spawn(move || {
        let dl = Instant::now() + Duration::from_secs(5);
        while !legacy_ready_w.is_file() {
            assert!(Instant::now() < dl, "legacy ready_file never written");
            thread::sleep(Duration::from_millis(20));
        }
        legacy_sig_w.store(libc::SIGTERM, Ordering::SeqCst);
    });
    let legacy_rc = hold_locks_with_teardown(
        &ws,
        &mut conn,
        HoldOptions {
            locks: vec!["sparks".into(), "gpu:1".into()],
            pool: None,
            prefer: None,
            pool_allow: Vec::new(),
            fallback: Vec::new(),
            probe_ssh: false,
            exclusive: false,
            wait_secs: 5,
            wait_deadline: None,
            max_run_secs: None,
            stop_grace_secs: 5,
            is_gate: false,
            ready_file: Some(&legacy_ready_path),
            container: None,
            owner: "agy",
            task: Some("legacy-hold-ready"),
            branch: None,
            sha: None,
            wait_fenced: false,
            allow_drained: false,
        },
        &legacy_sig,
        Duration::from_secs(3),
        Duration::from_secs(3),
        |_ws, _conn, _ctx| Ok(()),
    )
    .unwrap();
    legacy_stopper.join().unwrap();
    assert_eq!(legacy_rc, 128 + libc::SIGTERM);
    let legacy_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&legacy_ready_path).unwrap()).unwrap();
    assert_eq!(legacy_json["locks_held"], serde_json::json!(["sparks", "gpu0"]));
    assert_eq!(
        legacy_json["pool_grants"]["sparks"],
        serde_json::json!(["ostrich", "dodo", "emu", "kiwi"])
    );
    assert_eq!(
        legacy_json["env"]["PEERSWARM_SPARK_HOSTS"],
        "ostrich,dodo,emu,kiwi"
    );

    // `granted_resources_json` MUST be preserved after release!
    let after_release: Option<String> = conn
        .query_row(
            "SELECT granted_resources_json FROM resource_tickets WHERE seq = ?1",
            params![g1.ticket_seq],
            |r| r.get(0),
        )
        .unwrap();
    assert!(after_release.is_some(), "granted_resources_json must survive release");

    // 1e. Anti-collision picking: when an older feasible waiter pins `moa` (waiting on busy `gpu0`),
    //     a younger `sparks:1` MUST avoid `moa` and pick `rhea` instead!
    let (pid, ticks) = current_pid_and_ticks();
    let h_gpu0 = make_pool_ticket(1, &["gpu0"], "held", pid, ticks, None, None, None, None);
    let q_older_moa = make_pool_ticket(2, &["gpu0", "moa"], "queued", pid, ticks, None, None, None, None);
    let q_young_s1 = make_pool_ticket(3, &["sparks:1"], "queued", pid, ticks, None, None, None, None);
    let mut allocs = HashMap::new();
    insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
    let (slots, bf, _) = evaluate_grant_eligibility_at(
        &ws,
        3,
        &["sparks:1".into()],
        false,
        false,
        None,
        false,
        80,
        &HashSet::new(),
        &[h_gpu0],
        &[q_older_moa, q_young_s1],
        &allocs,
        1_800_000_000.0,
    )
    .expect("younger sparks:1 must surplus-bypass and pick non-moa");
    assert!(bf.is_none());
    assert!(
        slots.contains_key("rhea") && !slots.contains_key("moa"),
        "anti-collision must skip older-pinned 'moa' and pick 'rhea', got: {slots:?}"
    );
}

// =========================================================================
// Suite 2: Full-N reservation (`claude #3`) + No `#876` credit on `build`
//          for `sparks:1,build` (`claude F`)
// =========================================================================
#[test]
fn suite2_full_n_reservation_and_no_876_credit_for_pool_count_tickets() {
    let (_tmp, ws, _conn) = setup_ws(POOL_CLUSTER_TOML, true);
    let (pid, ticks) = current_pid_and_ticks();
    let now = 1_800_000_000.0;

    // 2a. Exact `claude #3` scenario:
    //     H1 holds gpu0 + ostrich, H2 holds gpu1 + dodo (4 Sparks free: moa, rhea, kiwi, emu).
    //     O (#3) queued on sparks:3, gpu:1.
    //     Younger unbounded K (#4) on sparks:2 MUST BE BLOCKED (4 - 2 = 2 < 3)!
    //     Younger unbounded K2 (#5) on sparks:1 CAN surplus-bypass (4 - 1 = 3 >= 3)!
    let h1 = make_pool_ticket(1, &["gpu0", "ostrich"], "held", pid, ticks, None, None, None, None);
    let h2 = make_pool_ticket(2, &["gpu1", "dodo"], "held", pid, ticks, None, None, None, None);
    let o = make_pool_ticket(3, &["gpu:1", "sparks:3"], "queued", pid, ticks, None, None, None, None);
    let k_s2 = make_pool_ticket(4, &["sparks:2"], "queued", pid, ticks, None, None, None, None);
    let mut allocs = HashMap::new();
    insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
    insert_alloc(&mut allocs, 1, "ostrich", vec![0]);
    insert_alloc(&mut allocs, 2, "gpu1", vec![0]);
    insert_alloc(&mut allocs, 2, "dodo", vec![0]);

    assert!(
        evaluate_grant_eligibility_at(
            &ws,
            4,
            &["sparks:2".into()],
            false,
            false,
            None,
            false,
            80,
            &HashSet::new(),
            &[h1.clone(), h2.clone()],
            &[o.clone(), k_s2],
            &allocs,
            now,
        )
        .is_none(),
        "claude #3: younger unbounded sparks:2 MUST be blocked behind O=sparks:3,gpu:1 when only 4 Sparks are free"
    );

    let k_s1 = make_pool_ticket(5, &["sparks:1"], "queued", pid, ticks, None, None, None, None);
    let (s1_slots, s1_bf, _) = evaluate_grant_eligibility_at(
        &ws,
        5,
        &["sparks:1".into()],
        false,
        false,
        None,
        false,
        80,
        &HashSet::new(),
        &[h1, h2],
        &[o, k_s1],
        &allocs,
        now,
    )
    .expect("sparks:1 leaves 3 free >= 3 needed by O, so surplus bypass must succeed");
    assert!(s1_bf.is_none());
    assert_eq!(s1_slots.len(), 1);

    // 2b. Exact `claude F` scenario: no `#876` bottleneck collapse or handoff credit on `build`
    //     for `sparks:1,build` tickets!
    //     Hold all 6 Sparks + 1 `build` slot (so 4 of 5 `build` slots are free).
    //     Queue 4 older waiters O1..O4 on `["build", "sparks:1"]`.
    //     Without Fix F, `resource_capacity("sparks:1") == 1` would collapse all 4 into 1 reserved
    //     `build` slot (or credit a holder to 0) and wrongly let younger unbounded `build` jump ahead!
    //     With Fix F, all 4 reserve 4 full `build` slots (4 free < 1 + 4 -> BLOCKED)!
    let h_all = make_pool_ticket(
        10,
        &["build", "ostrich", "dodo", "emu", "kiwi", "rhea", "moa"],
        "held",
        pid,
        ticks,
        None,
        None,
        None,
        None,
    );
    let mut allocs2 = HashMap::new();
    insert_alloc(&mut allocs2, 10, "build", vec![0]);
    for sp in ["ostrich", "dodo", "emu", "kiwi", "rhea", "moa"] {
        insert_alloc(&mut allocs2, 10, sp, vec![0]);
    }
    let o1 = make_pool_ticket(11, &["build", "sparks:1"], "queued", pid, ticks, None, None, None, None);
    let o2 = make_pool_ticket(12, &["build", "sparks:1"], "queued", pid, ticks, None, None, None, None);
    let o3 = make_pool_ticket(13, &["build", "sparks:1"], "queued", pid, ticks, None, None, None, None);
    let o4 = make_pool_ticket(14, &["build", "sparks:1"], "queued", pid, ticks, None, None, None, None);
    let k_build = make_pool_ticket(15, &["build"], "queued", pid, ticks, None, None, None, None);
    assert!(
        evaluate_grant_eligibility_at(
            &ws,
            15,
            &["build".into()],
            false,
            false,
            None,
            false,
            80,
            &HashSet::new(),
            &[h_all.clone()],
            &[o1.clone(), o2.clone(), o3.clone(), o4.clone(), k_build],
            &allocs2,
            now,
        )
        .is_none(),
        "claude F: 4 older `sparks:1,build` waiters MUST reserve 4 full `build` slots with zero #876 collapse/credit"
    );

    // Also verify when K ITSELF has `<pool>:N` (`sparks:1,build`), K receives NO `#876` handoff
    // credit from a running `build+export-mem` holder on `build`!
    let h_em = make_pool_ticket(20, &["build", "export-mem"], "held", pid, ticks, None, None, None, None);
    let h_b1 = make_pool_ticket(21, &["build"], "held", pid, ticks, None, None, None, None);
    let h_b2 = make_pool_ticket(22, &["build"], "held", pid, ticks, None, None, None, None);
    let h_b3 = make_pool_ticket(23, &["build"], "held", pid, ticks, None, None, None, None);
    // 4 of 5 build slots used (1 free); O (#24) waits on `build+export-mem`.
    // Normally pure `build` gets #876 handoff credit from H20 (reserving 0 extra build slots).
    // For count-requesting `K = sparks:1,build` (#25), Fix F skips #876 handoff credit -> BLOCKED!
    let o_em = make_pool_ticket(24, &["build", "export-mem"], "queued", pid, ticks, None, None, None, None);
    let k_pool_b = make_pool_ticket(25, &["build", "sparks:1"], "queued", pid, ticks, None, None, None, None);
    let mut allocs3 = HashMap::new();
    insert_alloc(&mut allocs3, 20, "build", vec![0]);
    insert_alloc(&mut allocs3, 20, "export-mem", vec![0]);
    insert_alloc(&mut allocs3, 21, "build", vec![1]);
    insert_alloc(&mut allocs3, 22, "build", vec![2]);
    insert_alloc(&mut allocs3, 23, "build", vec![3]);
    assert!(
        evaluate_grant_eligibility_at(
            &ws,
            25,
            &["build".into(), "sparks:1".into()],
            false,
            false,
            None,
            false,
            80,
            &HashSet::new(),
            &[h_em, h_b1, h_b2, h_b3],
            &[o_em, k_pool_b],
            &allocs3,
            now,
        )
        .is_none(),
        "claude F: count-requesting K=sparks:1,build must NOT take #876 handoff credit on `build`"
    );

    // 2c. Combined older concrete pin + older pool count vs younger concrete pin:
    //     `build` is full (5/5 held bounded until now+3600), both GPUs (`gpu0`, `gpu1`) are free.
    //     O1 (#31) waits on `["gpu0", "build"]` and O2 (#32) waits on `["gpu:1", "build"]`.
    //     Younger unbounded K (#33) pinning `gpu1` MUST BE BLOCKED (O1 needs gpu0, O2 needs gpu1!).
    //     Younger bounded K (#34) pinning `gpu1` with max_run=60 (release_by <= now+3600) BACKFILLS!
    let h_bfull = make_pool_ticket(
        30,
        &["build"],
        "held",
        pid,
        ticks,
        Some(3515),
        Some(now + 3600.0),
        None,
        None,
    );
    let mut allocs4 = HashMap::new();
    insert_alloc(&mut allocs4, 30, "build", vec![0, 1, 2, 3, 4]);
    let o_pin_g0 = make_pool_ticket(31, &["build", "gpu0"], "queued", pid, ticks, None, None, None, None);
    let o_cnt_g1 = make_pool_ticket(32, &["build", "gpu:1"], "queued", pid, ticks, None, None, None, None);
    let k_pin_g1_unb = make_pool_ticket(33, &["gpu1"], "queued", pid, ticks, None, None, None, None);
    assert!(
        evaluate_grant_eligibility_at(
            &ws,
            33,
            &["gpu1".into()],
            false,
            false,
            None,
            false,
            80,
            &HashSet::new(),
            &[h_bfull.clone()],
            &[o_pin_g0.clone(), o_cnt_g1.clone(), k_pin_g1_unb.clone()],
            &allocs4,
            now,
        )
        .is_none(),
        "unbounded concrete pin gpu1 MUST be blocked behind O1=gpu0+build + O2=gpu:1+build"
    );
    // W(K) must reflect now + 3600.0 (matching evaluate_grant_eligibility)!
    let w4 = compute_blocking_deadlines(
        &ws,
        &[h_bfull.clone()],
        &[o_pin_g0.clone(), o_cnt_g1.clone(), k_pin_g1_unb],
        &allocs4,
        34,
        now,
    );
    assert_eq!(w4.get(&33).copied().flatten(), Some(now + 3600.0));

    let k_pin_g1_bf = make_pool_ticket(34, &["gpu1"], "queued", pid, ticks, Some(60), None, None, None);
    let (bf_g1_slots, bf_g1_ahead, _) = evaluate_grant_eligibility_at(
        &ws,
        34,
        &["gpu1".into()],
        false,
        false,
        Some(60),
        false,
        80,
        &HashSet::new(),
        &[h_bfull],
        &[o_pin_g0, o_cnt_g1, k_pin_g1_bf],
        &allocs4,
        now,
    )
    .expect("bounded concrete pin gpu1 (release_by <= W(O2)) must backfill cleanly");
    assert_eq!(bf_g1_ahead, Some(32));
    assert_eq!(bf_g1_slots.get("gpu1"), Some(&vec![0]));
}

// =========================================================================
// Suite 3: Mixed `ostrich,sparks:5` with 5 eligible rejected (`codex #3`);
//          post-enqueue drain/dead-fence -> [INFEASIBLE] with 0 reservation
//          (`claude #4`, `codex #3`); `--wait-fenced` wakes on undrain/unfence
// =========================================================================
#[test]
fn suite3_infeasible_mixed_rejection_zero_reservation_and_wait_fenced_wakeup() {
    let (_tmp, ws, mut conn) = setup_ws(POOL_CLUSTER_TOML, true);

    // 3a. Drain `rhea` -> 5 eligible Sparks remain (`moa, kiwi, emu, dodo, ostrich`).
    //     Mixed `ostrich,sparks:5` needs 1 pinned + 5 unpinned = 6 > 5 -> REJECTED at enqueue!
    drain_resource(&ws, &mut conn, "rhea", "offline until Dec 27", "agy").unwrap();
    let err = acquire_ticket(
        &ws,
        &mut conn,
        &["ostrich".into(), "sparks:5".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "bad-mixed",
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("infeasible") && err.contains("rhea drained"),
        "codex #3: expected infeasible error for ostrich,sparks:5 with 5 eligible, got: {err}"
    );
    undrain_resource(&ws, &mut conn, "rhea", "agy").unwrap();

    // 3b. Enqueue `O = sparks:6` while all 6 Sparks are healthy (1 busy on `moa`).
    //     Then `drain rhea` -> `O` becomes `[INFEASIBLE]` and reserves 0 capacity so a younger
    //     feasible unbounded `sparks:2` grants IMMEDIATELY!
    let sib_moa = LiveSibling::spawn();
    let g_moa = acquire_ticket(
        &ws,
        &mut conn,
        &["moa".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "hold-moa",
    )
    .unwrap()
    .expect("hold moa");
    reassign_ticket_to_sibling(&conn, g_moa.ticket_seq, &sib_moa);

    // Insert queued `O = sparks:6` directly (simulating a waiter enqueued before drain).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (100, '[\"sparks:6\"]', 0, 0, 'queued', ?1, ?2, 'claude', 'wait-6', ?3)",
        params![sib_moa.pid, sib_moa.ticks, now_iso()],
    )
    .unwrap();

    // Before drain: younger unbounded `sparks:2` is blocked by feasible O (#100).
    let blocked = acquire_ticket(
        &ws,
        &mut conn,
        &["sparks:2".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "young-s2-blocked",
    )
    .unwrap();
    assert_eq!(blocked.unwrap_err(), EXIT_WAIT_TIMEOUT);

    // Drain `rhea` -> O (#100) becomes [INFEASIBLE] in `resource status` and reserves 0!
    drain_resource(&ws, &mut conn, "rhea", "maintenance", "agy").unwrap();
    let status = resource_status(&ws, &mut conn).unwrap();
    let sp_pool = status.pools.iter().find(|p| p.name == "sparks").unwrap();
    let o_row = sp_pool.queued.iter().find(|q| q.seq == 100).unwrap();
    assert!(
        o_row
            .infeasible_reason
            .as_deref()
            .is_some_and(|r| r.contains("rhea drained")),
        "expected [INFEASIBLE] reason mentioning rhea drained, got: {:?}",
        o_row.infeasible_reason
    );
    assert_eq!(sp_pool.feasible_queued_demand, 0);

    // Younger unbounded `sparks:2` now grants IMMEDIATELY despite O (#100) still queued ahead!
    let g_young = acquire_ticket(
        &ws,
        &mut conn,
        &["sparks:2".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "young-s2-grants",
    )
    .unwrap()
    .expect("younger feasible unbounded sparks:2 must grant while older sparks:6 is infeasible");
    assert_eq!(
        g_young.pool_grants.get("sparks"),
        Some(&vec!["kiwi".to_string(), "emu".to_string()])
    );
    release_ticket(&mut conn, g_young.ticket_seq).unwrap();
    release_ticket(&mut conn, g_moa.ticket_seq).unwrap();

    // 3c. `--wait-fenced` wakes on `undrain`:
    //     Remove #100 and enqueue `sparks:6` with `wait_fenced = true` while `rhea` is drained,
    //     then undrain `rhea` from another thread -> grants all 6 Sparks!
    release_ticket(&mut conn, 100).unwrap();
    let ws_u = ws.clone();
    let undrainer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(350));
        let mut c = open_workspace_db(&ws_u).unwrap();
        undrain_resource(&ws_u, &mut c, "rhea", "agy").unwrap();
    });
    let g_woke = acquire_ticket_with_options_deadline(
        &ws,
        &mut conn,
        &["sparks:6".into()],
        false,
        false,
        5,
        Instant::now() + Duration::from_secs(5),
        None,
        false,
        10,
        "agy",
        "wait-fenced-undrain",
        &TicketMeta::default(),
        true,  // wait_fenced
        false, // allow_drained
    )
    .unwrap()
    .expect("sparks:6 --wait-fenced must wake and grant after undrain");
    undrainer.join().unwrap();
    assert_eq!(g_woke.pool_grants.get("sparks").unwrap().len(), 6);
    release_ticket(&mut conn, g_woke.ticket_seq).unwrap();

    // 3d. Dead-fenced `gpu0` makes `gpu:2` infeasible -> younger `gpu:1` grants on `gpu1`,
    //     and `gpu:2 --wait-fenced` wakes once `manual_release --force` unfences `gpu0`!
    let sib_gpu0 = LiveSibling::spawn();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, fence_reason, created_at, granted_at)
         VALUES (200, '[\"gpu0\"]', '[\"gpu0\"]', 'held', ?1, ?2, 'agy', 'stuck', 'container still running', ?3, ?3)",
        params![sib_gpu0.pid, sib_gpu0.ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (200, 'gpu0', 0)",
        [],
    )
    .unwrap();

    // Without --wait-fenced: rejected at enqueue.
    assert!(
        acquire_ticket(&ws, &mut conn, &["gpu:2".into()], false, false, 0, None, false, 10, "agy", "gpu2-no-wf")
            .is_err()
    );

    // With --wait-fenced: wakes up once #200 is force-released!
    let ws_f = ws.clone();
    let unfencer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(350));
        let mut c = open_workspace_db(&ws_f).unwrap();
        manual_release(&mut c, 200, true).unwrap();
    });
    let g_gpu2 = acquire_ticket_with_options_deadline(
        &ws,
        &mut conn,
        &["gpu:2".into()],
        false,
        false,
        5,
        Instant::now() + Duration::from_secs(5),
        None,
        false,
        10,
        "agy",
        "wait-fenced-unfence",
        &TicketMeta::default(),
        true,
        false,
    )
    .unwrap()
    .expect("gpu:2 --wait-fenced must wake after dead-fenced gpu0 is unfenced");
    unfencer.join().unwrap();
    assert_eq!(
        g_gpu2.pool_grants.get("gpu"),
        Some(&vec!["gpu0".to_string(), "gpu1".to_string()])
    );
    release_ticket(&mut conn, g_gpu2.ticket_seq).unwrap();
}

// =========================================================================
// Suite 4: Healthy remote `fenced_job_id` NOT dead-fenced (`claude #5`);
//          active `"teardown in progress"` with live supervisor NOT
//          dead-fenced (`claude E`: waiting `gpu:2` holds `gpu1` during
//          `gpu0` teardown!)
// =========================================================================
#[test]
fn suite4_healthy_remote_fence_and_live_teardown_are_busy_not_dead_fenced() {
    let (_tmp, ws, _conn) = setup_ws(POOL_CLUSTER_TOML, true);
    let (live_pid, live_ticks) = current_pid_and_ticks();
    let now = 1_800_000_000.0;
    let empty_drains = BTreeMap::new();

    // 4a. Healthy remote supervised job (`fenced_job_id = Some(42)`, `fence_reason = None`, live PID)
    //     holding `gpu0` is BUSY, NOT dead-fenced (`claude #5`).
    let h_remote = make_pool_ticket(1, &["gpu0"], "held", live_pid, live_ticks, None, None, Some(42), None);
    assert!(!is_held_ticket_dead_fenced(&h_remote));
    let mut allocs = HashMap::new();
    insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
    let df = dead_fenced_resources(&[h_remote.clone()], &allocs);
    assert!(df.is_empty(), "healthy remote fenced_job_id must NOT be dead-fenced");

    let q_gpu2 = make_pool_ticket(2, &["gpu:2"], "queued", live_pid, live_ticks, None, None, None, None);
    let q_gpu1 = make_pool_ticket(3, &["gpu:1"], "queued", live_pid, live_ticks, None, None, None, None);
    assert!(
        check_ticket_feasibility(&ws, &q_gpu2.resources, false, false, &empty_drains, &df, &BTreeMap::new()).is_ok(),
        "gpu:2 must stay FEASIBLE behind healthy remote fenced_job_id"
    );
    assert!(
        evaluate_grant_eligibility_with_drains_at(
            &ws,
            3,
            &["gpu:1".into()],
            false,
            false,
            None,
            false,
            80,
            false,
            &HashSet::new(),
            &[h_remote],
            &[q_gpu2.clone(), q_gpu1.clone()],
            &allocs,
            &empty_drains,
            now,
        )
        .is_none(),
        "waiting gpu:2 must hold reservation on gpu1 behind healthy remote fenced_job_id"
    );

    // 4b. Active `"teardown in progress"` (`fence_reason = Some("teardown in progress")`, live PID,
    //     `release_by_epoch = None`) on `gpu0`: BUSY, NOT dead-fenced (`claude E`)!
    //     Waiting `gpu:2` stays FEASIBLE and holds `gpu1` against BOTH unbounded AND bounded `gpu:1`!
    let h_td = make_pool_ticket(
        1,
        &["gpu0"],
        "held",
        live_pid,
        live_ticks,
        None,
        None,
        None,
        Some(TEARDOWN_IN_PROGRESS_FENCE),
    );
    assert!(!is_held_ticket_dead_fenced(&h_td));
    let df_td = dead_fenced_resources(&[h_td.clone()], &allocs);
    assert!(
        df_td.is_empty(),
        "claude E: live 'teardown in progress' must NOT be dead-fenced"
    );
    assert!(
        check_ticket_feasibility(&ws, &q_gpu2.resources, false, false, &empty_drains, &df_td, &BTreeMap::new()).is_ok(),
        "claude E: waiting gpu:2 must NEVER drop to [INFEASIBLE] during sibling gpu0 teardown"
    );
    for max_run in [None, Some(300u64)] {
        assert!(
            evaluate_grant_eligibility_with_drains_at(
                &ws,
                3,
                &["gpu:1".into()],
                false,
                false,
                max_run,
                false,
                80,
                false,
                &HashSet::new(),
                &[h_td.clone()],
                &[q_gpu2.clone(), q_gpu1.clone()],
                &allocs,
                &empty_drains,
                now,
            )
            .is_none(),
            "claude E: gpu:1 (max_run={max_run:?}) must NOT steal gpu1 while gpu:2 waits on gpu0 teardown"
        );
    }

    // 4c. Contrast: dead supervisor on fenced job OR non-provisional fence_reason IS dead-fenced!
    let h_dead_sup = make_pool_ticket(1, &["gpu0"], "held", 99_999_999, 1, None, None, Some(42), None);
    assert!(is_held_ticket_dead_fenced(&h_dead_sup));
    let h_hard_reason = make_pool_ticket(
        1,
        &["gpu0"],
        "held",
        live_pid,
        live_ticks,
        None,
        None,
        None,
        Some("container still running"),
    );
    assert!(is_held_ticket_dead_fenced(&h_hard_reason));
}

// =========================================================================
// Suite 5: Drained & dead-fenced omitted from `W(T)` (`claude #6`);
//          `drain` blocks new explicit pins + non-pool hosts (`maxq`),
//          reports `draining` -> `drained`, allows nested & `--allow-drained`
// =========================================================================
#[test]
fn suite5_drained_and_dead_fenced_omitted_from_w_and_drain_lifecycle() {
    let (_tmp, ws, mut conn) = setup_ws(POOL_CLUSTER_TOML, true);
    let (pid, ticks) = current_pid_and_ticks();
    let now = 1_800_000_000.0;

    // 5a. `claude #6`: `rhea` is drained (0 held slots!), `moa` is dead-fenced (`release_by = None`),
    //     and the remaining 4 eligible Sparks (`kiwi, emu, dodo, ostrich`) are all held bounded
    //     until `now + 3600.0`.
    //     If drained `rhea` or dead-fenced `moa` leaked into `W(O)`, `W(O)` would drop to `None`!
    //     Omitting both gives `W(sparks:1) == Some(now + 3600.0)` AND `W(sparks:4) == Some(now + 3600.0)`!
    let mut drains = BTreeMap::new();
    drains.insert(
        "rhea".to_string(),
        ResourceDrain {
            resource: "rhea".to_string(),
            reason: "offline".to_string(),
            drained_by: "agy".to_string(),
            drained_at: "2026-12-25T12:00:00Z".to_string(),
        },
    );
    let h_dead_moa = make_pool_ticket(
        1,
        &["moa"],
        "held",
        pid,
        ticks,
        None,
        None,
        None,
        Some("container still running"),
    );
    let h_bounded = make_pool_ticket(
        2,
        &["kiwi", "emu", "dodo", "ostrich"],
        "held",
        pid,
        ticks,
        Some(3515),
        Some(now + 3600.0),
        None,
        None,
    );
    let mut allocs = HashMap::new();
    insert_alloc(&mut allocs, 1, "moa", vec![0]);
    for sp in ["kiwi", "emu", "dodo", "ostrich"] {
        insert_alloc(&mut allocs, 2, sp, vec![0]);
    }
    let q_s1 = make_pool_ticket(3, &["gpu0", "sparks:1"], "queued", pid, ticks, None, None, None, None);
    let q_s4 = make_pool_ticket(4, &["gpu1", "sparks:4"], "queued", pid, ticks, None, None, None, None);
    let w_map = compute_blocking_deadlines_with_drains(
        &ws,
        &[h_dead_moa.clone(), h_bounded.clone()],
        &[q_s1.clone(), q_s4.clone()],
        &allocs,
        &drains,
        10,
        now,
    );
    assert_eq!(
        w_map.get(&3).copied().flatten(),
        Some(now + 3600.0),
        "claude #6: drained rhea and dead-fenced moa must be omitted from W(sparks:1)"
    );
    assert_eq!(
        w_map.get(&4).copied().flatten(),
        Some(now + 3600.0),
        "claude #6: drained rhea and dead-fenced moa must be omitted from W(sparks:4)"
    );

    // Bounded backfill on free `gpu0` (release_by = now + 1885 <= now + 3600) MUST succeed!
    let k_bf = make_pool_ticket(5, &["gpu0"], "queued", pid, ticks, Some(1800), None, None, None);
    let bf_res = evaluate_grant_eligibility_with_drains_at(
        &ws,
        5,
        &["gpu0".into()],
        false,
        false,
        Some(1800),
        false,
        80,
        false,
        &HashSet::new(),
        &[h_dead_moa, h_bounded],
        &[q_s1, k_bf],
        &allocs,
        &drains,
        now,
    );
    assert!(
        bf_res.is_some(),
        "bounded gpu0 must backfill cleanly when W(sparks:1) omits drained/dead-fenced Sparks"
    );

    // 5b. Non-pool host `maxq` drain lifecycle: `draining` -> `drained`, blocks new explicit pins,
    //     allows nested inside existing lease AND `--allow-drained` maintenance jobs!
    let g_maxq = acquire_ticket(
        &ws,
        &mut conn,
        &["maxq".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "hold-maxq",
    )
    .unwrap()
    .expect("hold maxq");

    let dr = drain_resource(&ws, &mut conn, "maxq", "WSL driver update", "operator").unwrap();
    assert_eq!(dr.state, "draining");
    assert_eq!(dr.held_slots, 1);

    let st1 = resource_status(&ws, &mut conn).unwrap();
    let maxq_e1 = st1.resources.iter().find(|r| r.name == "maxq").unwrap();
    assert_eq!(maxq_e1.drain_state.as_deref(), Some("draining"));
    assert_eq!(maxq_e1.drain_reason.as_deref(), Some("WSL driver update"));

    // Nested command inside the existing held `maxq` lease (our own PID is in `ancestor_pids`)
    // MUST still pass through even while `maxq` is draining!
    let nested = acquire_ticket(
        &ws,
        &mut conn,
        &["maxq".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "nested-inside-draining-maxq",
    )
    .unwrap()
    .expect("nested acquisition inside existing held lease must pass through while draining");
    release_ticket(&mut conn, nested.ticket_seq).unwrap();

    // Release outer `maxq` -> status transitions from `draining` to `drained`!
    release_ticket(&mut conn, g_maxq.ticket_seq).unwrap();
    let st2 = resource_status(&ws, &mut conn).unwrap();
    let maxq_e2 = st2.resources.iter().find(|r| r.name == "maxq").unwrap();
    assert_eq!(maxq_e2.drain_state.as_deref(), Some("drained"));
    assert_eq!(maxq_e2.held_slots, 0);

    // New explicit pin on drained `maxq` WITHOUT `--allow-drained` -> REJECTED!
    let err_pin = acquire_ticket(
        &ws,
        &mut conn,
        &["maxq".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "new-maxq-pin",
    )
    .unwrap_err()
    .to_string();
    assert!(
        err_pin.contains("drained"),
        "expected drained refusal on explicit maxq pin, got: {err_pin}"
    );

    // Maintenance job with `--allow-drained` -> ALLOWED!
    let g_maint = acquire_ticket_with_options_deadline(
        &ws,
        &mut conn,
        &["maxq".into()],
        false,
        false,
        0,
        Instant::now() + Duration::from_secs(5),
        None,
        false,
        10,
        "operator",
        "maint-maxq",
        &TicketMeta::default(),
        false,
        true, // allow_drained
    )
    .unwrap()
    .expect("--allow-drained maintenance job must acquire drained maxq");
    release_ticket(&mut conn, g_maint.ticket_seq).unwrap();

    // Undrain `maxq` -> normal explicit pins succeed again!
    assert!(undrain_resource(&ws, &mut conn, "maxq", "operator").unwrap());
    let g_after = acquire_ticket(
        &ws,
        &mut conn,
        &["maxq".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "after-undrain",
    )
    .unwrap()
    .expect("normal maxq pin must succeed after undrain");
    release_ticket(&mut conn, g_after.ticket_seq).unwrap();
}

// =========================================================================
// Suite 6: `kakapo` `cap=3` + `kakapo-gpu` companion (`claude G` & `claude #9`)
// =========================================================================
#[test]
fn suite6_dual_use_kakapo_builds_allowed_for_sparks1_and_starvation_free_for_sparks8() {
    let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_TOML, true);
    let (pid, ticks) = current_pid_and_ticks();
    let now = 1_800_000_000.0;
    let empty_drains = BTreeMap::new();

    // 6a. `sparks:8` atomically acquires all 3 slots on `kakapo` + `kakapo-gpu` companion +
    //     all 3 slots on `cassowary` + `cassowary-gpu` + all 6 dedicated Sparks!
    let g8 = acquire_ticket(
        &ws,
        &mut conn,
        &["sparks:8".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "all-8-sparks",
    )
    .unwrap()
    .expect("sparks:8 grant");
    assert_eq!(g8.slots.get("kakapo"), Some(&vec![0, 1, 2]));
    assert_eq!(g8.slots.get("kakapo-gpu"), Some(&vec![0]));
    assert_eq!(g8.slots.get("cassowary"), Some(&vec![0, 1, 2]));
    assert_eq!(g8.slots.get("cassowary-gpu"), Some(&vec![0]));
    assert_eq!(g8.pool_grants.get("sparks").unwrap().len(), 8);
    release_ticket(&mut conn, g8.ticket_seq).unwrap();

    // 6b. `claude G`: All 6 dedicated Sparks (`moa..ostrich`) are busy.
    //     Waiting `sparks:1` (`seed_need = 1.saturating_sub(6) = 0`) MUST allow unbounded
    //     `kakapo` builds (both when `kakapo` is idle 0/3 AND when `kakapo` already has 1/3 build)!
    let h_ded = make_pool_ticket(
        1,
        &["moa", "rhea", "kiwi", "emu", "dodo", "ostrich"],
        "held",
        pid,
        ticks,
        Some(3515),
        Some(now + 3600.0),
        None,
        None,
    );
    let mut allocs = HashMap::new();
    for sp in ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich"] {
        insert_alloc(&mut allocs, 1, sp, vec![0]);
    }
    let q_s1 = make_pool_ticket(2, &["sparks:1"], "queued", pid, ticks, None, None, None, None);
    let k_kakapo = make_pool_ticket(3, &["kakapo"], "queued", pid, ticks, None, None, None, None);
    let grant_kakapo = evaluate_grant_eligibility_with_drains_at(
        &ws,
        3,
        &["kakapo".into()],
        false,
        false,
        None,
        false,
        80,
        false,
        &HashSet::new(),
        &[h_ded.clone()],
        &[q_s1.clone(), k_kakapo],
        &allocs,
        &empty_drains,
        now,
    );
    assert!(
        grant_kakapo.is_some(),
        "claude G: waiting sparks:1 with 6 busy dedicated Sparks MUST allow unbounded kakapo builds"
    );

    // 6c. `claude #9`: Continuous stream of `kakapo` builds CANNOT starve `sparks:8`, while a
    //     bounded `kakapo` build CAN backfill when `release_by <= W(sparks:8)`!
    let h_kbuild = make_pool_ticket(
        4,
        &["kakapo"],
        "held",
        pid,
        ticks,
        Some(215),
        Some(now + 300.0),
        None,
        None,
    );
    insert_alloc(&mut allocs, 4, "kakapo", vec![0]);
    let q_s8 = make_pool_ticket(5, &["sparks:8"], "queued", pid, ticks, None, None, None, None);
    let k_unbounded = make_pool_ticket(6, &["kakapo"], "queued", pid, ticks, None, None, None, None);
    assert!(
        evaluate_grant_eligibility_with_drains_at(
            &ws,
            6,
            &["kakapo".into()],
            false,
            false,
            None,
            false,
            80,
            false,
            &HashSet::new(),
            &[h_ded.clone(), h_kbuild.clone()],
            &[q_s8.clone(), k_unbounded],
            &allocs,
            &empty_drains,
            now,
        )
        .is_none(),
        "claude #9: unbounded kakapo build MUST be blocked behind waiting sparks:8 (no starvation!)"
    );

    // W(sparks:8) = now + 3600.0 (from the 6 bounded dedicated Sparks).
    // Bounded `kakapo` build with max_run=1000 (release_by = now + 1085 <= now + 3600) BACKFILLS!
    let k_bounded_fit = make_pool_ticket(7, &["kakapo"], "queued", pid, ticks, Some(1000), None, None, None);
    let (bf_slots, bf_ahead, _) = evaluate_grant_eligibility_with_drains_at(
        &ws,
        7,
        &["kakapo".into()],
        false,
        false,
        Some(1000),
        false,
        80,
        false,
        &HashSet::new(),
        &[h_ded.clone(), h_kbuild.clone()],
        &[q_s8.clone(), k_bounded_fit],
        &allocs,
        &empty_drains,
        now,
    )
    .expect("claude #9: bounded kakapo build with release_by <= W(sparks:8) MUST backfill");
    assert_eq!(bf_ahead, Some(5));
    assert_eq!(bf_slots.get("kakapo"), Some(&vec![1]));

    // Bounded `kakapo` build exceeding W(sparks:8) (max_run=4000 -> release_by = now + 4085 > 3600) BLOCKED!
    let k_bounded_too_long = make_pool_ticket(8, &["kakapo"], "queued", pid, ticks, Some(4000), None, None, None);
    assert!(
        evaluate_grant_eligibility_with_drains_at(
            &ws,
            8,
            &["kakapo".into()],
            false,
            false,
            Some(4000),
            false,
            80,
            false,
            &HashSet::new(),
            &[h_ded, h_kbuild],
            &[q_s8, k_bounded_too_long],
            &allocs,
            &empty_drains,
            now,
        )
        .is_none(),
        "claude #9: bounded kakapo build exceeding W(sparks:8) MUST be blocked"
    );
}

// =========================================================================
// Suite 7: Cutover, v30_migrated_at guard, legacy bare `sparks` post-3b,
//          two-directional mode fence, rollback, and Step 3a fail-closed
//          teardown (`claude A/B/C/H`, `codex #4634`, `claude #42442 Note 1`)
// =========================================================================
#[test]
fn suite7_cutover_v30_migrated_guard_legacy_sparks_mode_fence_and_step3a_teardown() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();

    // Start on Step 3a: OLD `peerswarm.toml` (no allocatable pools, no `fail_closed_teardown`).
    std::fs::write(repo.join("peerswarm.toml"), LEGACY_CLUSTER_TOML).unwrap();
    let ws_old = Workspace::load_from_root(repo.clone()).unwrap();
    assert!(!ws_old.config_pools_active());
    let mut conn = open_workspace_db(&ws_old).unwrap();
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));
    assert!(get_meta(&conn, "v30_migrated_at").is_some());

    // 7a. Step 3a (`claude C`): unchanged `peerswarm.toml` keeps fail-closed teardown on
    //     `gpu0` AND `export-mem` (and `sparks`), while `build` stays non-fail-closed!
    assert!(workspace_resource_requires_fail_closed_teardown(&ws_old, "gpu0"));
    assert!(workspace_resource_requires_fail_closed_teardown(&ws_old, "export-mem"));
    assert!(workspace_resource_requires_fail_closed_teardown(&ws_old, "sparks"));
    assert!(!workspace_resource_requires_fail_closed_teardown(&ws_old, "build"));

    // Verify end-to-end teardown fencing on `export-mem` with a failing container check in Step 3a!
    let mock_bin = tmp.path().join("mock-bin-3a");
    std::fs::create_dir_all(&mock_bin).unwrap();
    let fake_docker = mock_bin.join("docker");
    std::fs::write(&fake_docker, "#!/usr/bin/env bash\nexit 1\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_docker, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let tools = TeardownTools::with_mock_dir(&mock_bin, tmp.path().join("proc-empty"));
    let g_em = acquire_ticket(
        &ws_old,
        &mut conn,
        &["export-mem".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "step3a-export-mem",
    )
    .unwrap()
    .expect("step3a export-mem");
    let td_res = verify_and_stop_workload_teardown_with_tools(
        &ws_old,
        &conn,
        &TeardownContext {
            ticket_seq: g_em.ticket_seq,
            owner_pid: g_em.pid,
            resources: &g_em.resources,
            allocated_slots: &g_em.slots,
            container: None,
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: false,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_secs(2),
        },
        &tools,
    );
    assert!(
        td_res.is_err(),
        "claude C: Step 3a unchanged peerswarm.toml MUST fail-closed on export-mem when docker inventory fails"
    );
    release_ticket(&mut conn, g_em.ticket_seq).unwrap();

    // 7b. Claude #42442 Note 1: `pool-mode enable` allows pre-v30 `held` tickets (e.g. `maxq`)
    //     while REFUSING pre-v30 `queued` tickets (on ANY lock, e.g. `build`)!
    let (pid, ticks) = current_pid_and_ticks();
    let sib_pre_held = LiveSibling::spawn();
    let sib_pre_queued = LiveSibling::spawn();
    set_meta(&conn, "v30_migrated_at", "2026-12-25T10:00:00Z").unwrap();
    // Insert pre-v30 HELD ticket on `maxq` from an independent sibling process (allowed!).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (50, '[\"maxq\"]', 'held', ?1, ?2, 'claude', 'pre-v30-encode', '2026-12-25T09:00:00Z', '2026-12-25T09:00:00Z')",
        params![sib_pre_held.pid, sib_pre_held.ticks],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (50, 'maxq', 0)",
        [],
    )
    .unwrap();
    // Insert pre-v30 QUEUED ticket on `build` from an independent sibling process (MUST BLOCK enable!).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (51, '[\"build\"]', 'queued', ?1, ?2, 'codex', 'pre-v30-waiter', '2026-12-25T09:30:00Z')",
        params![sib_pre_queued.pid, sib_pre_queued.ticks],
    )
    .unwrap();

    // Write Step 3b config (new `ws_new`), keeping `ws_old` in memory to simulate a paused old client!
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    assert!(ws_new.config_pools_active());

    // Before pool-mode enable: new-config client with `wait_secs = 0` waits on `pools_active == 0`
    // without inserting a conflicting ticket and exits with `EXIT_WAIT_TIMEOUT` (`claude #4651 I1`)!
    let pre_enable_res = acquire_ticket(
        &ws_new,
        &mut conn,
        &["gpu:1".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "too-early",
    )
    .unwrap();
    assert_eq!(
        pre_enable_res.unwrap_err(),
        EXIT_WAIT_TIMEOUT,
        "new-config client with wait=0 before pool-mode enable must time out (75) without inserting a ticket"
    );
    let too_early_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resource_tickets WHERE command = 'too-early'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        too_early_rows, 0,
        "waiting for pool-mode enable must insert zero rows into resource_tickets"
    );

    // pool-mode enable MUST reject because of pre-v30 queued ticket #51!
    let err_pre_v30_q = pool_mode_enable(
        &ws_new,
        &mut conn,
        &[("rhea".into(), "offline until Dec 27".into())],
        "operator",
    )
    .unwrap_err()
    .to_string();
    assert!(
        err_pre_v30_q.contains("pre-v30 queued") && err_pre_v30_q.contains("#51"),
        "expected pre-v30 queued refusal listing #51, got: {err_pre_v30_q}"
    );

    // Release pre-v30 queued #51 (leaving pre-v30 HELD #50 on `maxq` running!): enable MUST SUCCEED!
    release_ticket(&mut conn, 51).unwrap();
    let enable_out = pool_mode_enable(
        &ws_new,
        &mut conn,
        &[("rhea".into(), "offline until Dec 27".into())],
        "operator",
    )
    .unwrap();
    assert!(enable_out.pools_active);
    assert_eq!(enable_out.drains_applied.len(), 1);
    assert_eq!(enable_out.drains_applied[0].resource, "rhea");
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("1"));
    // Pre-v30 held `maxq` ticket #50 is still untouched and held!
    let st_50: String = conn
        .query_row("SELECT state FROM resource_tickets WHERE seq = 50", [], |r| r.get(0))
        .unwrap();
    assert_eq!(st_50, "held");
    release_ticket(&mut conn, 50).unwrap();

    // 7c. Legacy bare `sparks` AFTER Step 3b (`claude A`, `codex #4634`):
    //     Expands at enqueue into concrete `["ostrich","dodo","emu","kiwi"]` (sorted by order)
    //     WITHOUT tripping self-guard or SQLite triggers, and exports literal `"sparks"` in
    //     `PEERSWARM_LOCKS_HELD` / `CUTEAFD_HW_LOCKS_HELD` + concrete hosts in `PEERSWARM_SPARK_HOSTS`!
    let env_out = tmp.path().join("legacy-sparks-env.txt");
    let script = format!(
        "printf 'LOCKS=%s\\nCOMPAT=%s\\nSPARKS=%s\\nGPU_DEV=%s\\nCUDA=%s\\n' \"$PEERSWARM_LOCKS_HELD\" \"$CUTEAFD_HW_LOCKS_HELD\" \"$PEERSWARM_SPARK_HOSTS\" \"$PEERSWARM_GPU_DEVICES\" \"${{CUDA_VISIBLE_DEVICES:-UNSET}}\" > {}",
        crate::tmux::shell_quote(&env_out.display().to_string())
    );
    let rc = exec_with_locks(
        &ws_new,
        &mut conn,
        ExecOptions {
            locks: vec!["sparks".into(), "gpu:1".into()],
            prefer: None,
            pool_allow: Vec::new(),
            exclusive: false,
            wait_secs: 5,
            wait_deadline: None,
            max_run_secs: None,
            no_backfill: false,
            stop_grace_secs: 10,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: Some("legacy-bare-sparks"),
            branch: None,
            sha: None,
            nice: None,
            wait_fenced: false,
            allow_drained: false,
            command: vec!["bash".into(), "-c".into(), script],
        },
    )
    .unwrap();
    assert_eq!(rc, 0);
    let captured = std::fs::read_to_string(&env_out).unwrap();
    let compat_line = captured
        .lines()
        .find_map(|l| l.strip_prefix("COMPAT="))
        .unwrap_or("");
    let compat_tokens: Vec<&str> = compat_line.split(',').collect();
    assert!(captured.contains("LOCKS=sparks,gpu0\n"), "captured:\n{captured}");
    assert!(
        compat_tokens.contains(&"sparks")
            && compat_tokens.contains(&"gpu0")
            && !compat_tokens.iter().any(|t| matches!(*t, "ostrich" | "dodo" | "emu" | "kiwi")),
        "CUTEAFD_HW_LOCKS_HELD must export literal 'sparks' + 'gpu0' (not concrete ostrich..kiwi), got:\n{captured}"
    );
    assert!(captured.contains("SPARKS=ostrich,dodo,emu,kiwi\n"), "captured:\n{captured}");
    assert!(captured.contains("GPU_DEV=0\n"), "captured:\n{captured}");
    assert!(captured.contains("CUDA=UNSET\n"), "must never blindly set CUDA_VISIBLE_DEVICES:\n{captured}");
    // Verify persisted `resources_json` stored the 4 concrete hosts, NOT literal `"sparks"`:
    let last_res_json: String = conn
        .query_row(
            "SELECT resources_json FROM resource_tickets ORDER BY seq DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let last_tokens: Vec<String> = serde_json::from_str(&last_res_json).unwrap();
    assert!(
        !last_tokens.iter().any(|t| t == "sparks")
            && ["ostrich", "dodo", "emu", "kiwi"]
                .iter()
                .all(|h| last_tokens.iter().any(|t| t == h)),
        "legacy bare sparks must expand in resources_json, got: {last_tokens:?}"
    );

    // 7d. Paused OLD-config client (`ws_old`) racing Step 3b (`pools_active == '1'`):
    //     MUST FAIL CLOSED on BOTH `sparks` AND `gpu0`/`moa` (`claude B`, `codex #4634`)!
    for lock in ["sparks", "gpu0", "moa"] {
        let err = acquire_ticket(
            &ws_old,
            &mut conn,
            &[lock.into()],
            false,
            false,
            0,
            None,
            false,
            10,
            "stale-old",
            "race-3b",
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("pool mode mismatch"),
            "stale old-config client requesting {lock} after Step 3b must fail closed, got: {err}"
        );
    }

    // 7e. Clean rollback (`claude H`): `pool-mode disable` blocks while active `sparks:1` exists,
    //     succeeds once released, and stale NEW-config client (`ws_new`) racing rollback FAILS CLOSED!
    let g_active = acquire_ticket(
        &ws_new,
        &mut conn,
        &["sparks:1".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "blocks-disable",
    )
    .unwrap()
    .expect("active sparks:1");
    assert!(
        pool_mode_disable(&ws_new, &mut conn, "operator").is_err(),
        "pool-mode disable must refuse while active sparks:1 ticket is held"
    );
    release_ticket(&mut conn, g_active.ticket_seq).unwrap();

    let dis_out = pool_mode_disable(&ws_new, &mut conn, "operator").unwrap();
    assert!(!dis_out.pools_active);
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));

    // Stale NEW-config client (`ws_new`) after rollback (`pools_active == 0`):
    // - Enqueue with `wait_secs = 0` times out (exit 75) with ZERO ticket rows inserted (`#4651 I1`)
    //   — never acquiring a conflicting slot while legacy mode is active!
    // - Grant-time fence on an already-queued ticket STILL fails closed with `pool mode mismatch`!
    for lock in ["gpu:1", "sparks:1", "gpu0", "ostrich"] {
        let res = acquire_ticket(
            &ws_new,
            &mut conn,
            &[lock.into()],
            false,
            false,
            0,
            None,
            false,
            10,
            "stale-new",
            "race-rollback",
        )
        .unwrap();
        assert_eq!(
            res.unwrap_err(),
            EXIT_WAIT_TIMEOUT,
            "new-config client requesting {lock} after rollback with wait=0 must not acquire or insert a ticket"
        );
    }
    let rollback_inserted: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resource_tickets WHERE command = 'race-rollback'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rollback_inserted, 0);
    // Also verify grant-time fence on an already-queued ticket when mode flips!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (900, '[\"gpu0\"]', 'queued', ?1, ?2, 'stale-new', 'queued-before-rollback', ?3)",
        params![pid, ticks, now_iso()],
    )
    .unwrap();
    let grant_err = try_grant_ticket_with_opts(
        &ws_new,
        &mut conn,
        900,
        &["gpu0".into()],
        &[],
        false,
        false,
        None,
        false,
        10,
        false,
        &HashSet::new(),
        None,
        &[],
        None,
    )
    .unwrap_err()
    .to_string();
    assert!(
        grant_err.contains("pool mode mismatch"),
        "grant-time mode fence must fail closed for stale new-config client, got: {grant_err}"
    );
    release_ticket(&mut conn, 900).unwrap();

    // 7f. Full rollback round-trip (`claude H` + `claude B`):
    //     After `pool-mode disable` and reverting to `ws_old`, legacy bare `"sparks"` works again,
    //     `pool-mode enable` REFUSES while legacy `"sparks"` is active (held OR queued!), and once
    //     released, re-enabling pool mode succeeds cleanly with zero lost state!
    let g_leg_sparks = acquire_ticket(
        &ws_old,
        &mut conn,
        &["sparks".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "rolled-back-legacy-sparks",
    )
    .unwrap()
    .expect("legacy sparks must succeed after rollback disable");
    let err_enable_held = pool_mode_enable(&ws_new, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_enable_held.contains("legacy 'sparks'"),
        "pool-mode enable must refuse while legacy 'sparks' is held, got: {err_enable_held}"
    );
    release_ticket(&mut conn, g_leg_sparks.ticket_seq).unwrap();

    // Also refuse when legacy 'sparks' is queued (even post-v30)!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (951, '[\"sparks\"]', 'queued', ?1, ?2, 'agy', 'queued-legacy-sparks', ?3)",
        params![pid, ticks, now_iso()],
    )
    .unwrap();
    let err_enable_queued = pool_mode_enable(&ws_new, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_enable_queued.contains("legacy 'sparks'") && err_enable_queued.contains("#951"),
        "pool-mode enable must refuse while legacy 'sparks' is queued, got: {err_enable_queued}"
    );
    release_ticket(&mut conn, 951).unwrap();

    // Re-enable succeeds cleanly!
    let re_enable = pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();
    assert!(re_enable.pools_active);
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("1"));

    // 7g. Durable job wrapper lock preservation + config-driven fail-closed SIGKILL & stop retention:
    //     - `jobs::exec_lock_tokens_preserving_legacy_aliases` keeps literal `"sparks"` for
    //       `job run --locks sparks,gpu:1` so `resource exec` exports `"sparks"` in `*_LOCKS_HELD`.
    let parsed_job_locks = ws_new
        .parse_resource_request(&["sparks".into(), "gpu:1".into()])
        .unwrap();
    assert_eq!(
        crate::jobs::exec_lock_tokens_preserving_legacy_aliases(&ws_new, &parsed_job_locks),
        vec!["sparks", "gpu:1"]
    );

    //     - Config-driven SIGKILL remote check (`resource.rs`): `moa` (`fail_closed_teardown=true`,
    //       `ssh_host="moa"`) FAILS CLOSED on SIGKILL, whereas `kakapo` (`fail_closed_teardown=false`)
    //       does NOT fail closed on SIGKILL!
    let ok_mock_bin = tmp.path().join("mock-bin-ok");
    std::fs::create_dir_all(&ok_mock_bin).unwrap();
    let ok_docker = ok_mock_bin.join("docker");
    std::fs::write(&ok_docker, "#!/usr/bin/env bash\nexit 0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&ok_docker, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let ok_tools = TeardownTools::with_mock_dir(&ok_mock_bin, tmp.path().join("proc-empty-2"));

    let g_moa_td = acquire_ticket(
        &ws_new,
        &mut conn,
        &["moa".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "sigkill-moa",
    )
    .unwrap()
    .expect("acquire moa for sigkill teardown test");
    let moa_sigkill_err = verify_and_stop_workload_teardown_with_tools(
        &ws_new,
        &conn,
        &TeardownContext {
            ticket_seq: g_moa_td.ticket_seq,
            owner_pid: g_moa_td.pid,
            resources: &g_moa_td.resources,
            allocated_slots: &g_moa_td.slots,
            container: None,
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: true,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_secs(2),
        },
        &ok_tools,
    )
    .unwrap_err();
    assert!(
        moa_sigkill_err.contains("remote fail-closed") && moa_sigkill_err.contains("moa"),
        "SIGKILL on remote fail-closed Spark 'moa' must fail closed, got: {moa_sigkill_err}"
    );
    release_ticket(&mut conn, g_moa_td.ticket_seq).unwrap();

    let g_kakapo_td = acquire_ticket(
        &ws_new,
        &mut conn,
        &["kakapo".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "sigkill-kakapo",
    )
    .unwrap()
    .expect("acquire kakapo for sigkill teardown test");
    verify_and_stop_workload_teardown_with_tools(
        &ws_new,
        &conn,
        &TeardownContext {
            ticket_seq: g_kakapo_td.ticket_seq,
            owner_pid: g_kakapo_td.pid,
            resources: &g_kakapo_td.resources,
            allocated_slots: &g_kakapo_td.slots,
            container: None,
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: true,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_secs(2),
        },
        &ok_tools,
    )
    .expect("SIGKILL on fail_closed_teardown=false 'kakapo' build must not falsely fail closed");
    release_ticket(&mut conn, g_kakapo_td.ticket_seq).unwrap();

    //     - `retain_local_hardware_on_stop_for_ws` fences held `moa` (`fail_closed_teardown=true`)
    //       while leaving CPU-only `build` unfenced!
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
         VALUES (777, 'stop-moa-test', 'ps-stop-moa-777', 'local', 'agy', '/tmp', '[\"moa\"]', 'sleep 60', '/tmp/777.log', '/tmp/777.exit', 'running', ?1)",
        params![now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, job_id, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (960, 777, '[\"sparks:1\"]', '[\"moa\"]', 'held', ?1, ?2, 'agy', 'stop-moa', ?3, ?3)",
        params![pid, ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (960, 'moa', 0)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, job_id, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (961, 777, '[\"build\"]', '[\"build\"]', 'held', ?1, ?2, 'agy', 'stop-build', ?3, ?3)",
        params![pid, ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (961, 'build', 0)",
        [],
    )
    .unwrap();
    let fenced_cnt =
        crate::jobs::retain_local_hardware_on_stop_for_ws(Some(&ws_new), &conn, 777).unwrap();
    assert_eq!(fenced_cnt, 1, "only moa (fail_closed_teardown=true) should be fenced on stop");
    let moa_fenced: Option<i64> = conn
        .query_row("SELECT fenced_job_id FROM resource_tickets WHERE seq = 960", [], |r| r.get(0))
        .unwrap();
    let build_fenced: Option<i64> = conn
        .query_row("SELECT fenced_job_id FROM resource_tickets WHERE seq = 961", [], |r| r.get(0))
        .unwrap();
    assert_eq!(moa_fenced, Some(777));
    assert_eq!(build_fenced, None);
    release_ticket(&mut conn, 960).unwrap();
    release_ticket(&mut conn, 961).unwrap();
}

// =========================================================================
// Suite 8: Nested `<pool>:k` with `k < outer_granted_count` refused (`claude #8`);
//          `exclusive-hosts` + `watch` + `schedule` + `usage` pool tokens
// =========================================================================
#[test]
fn suite8_nested_pool_refusal_and_exclusive_hosts_watch_schedule_pool_tokens() {
    let (_tmp, ws, mut conn) = setup_ws(POOL_CLUSTER_TOML, true);
    let (pid, ticks) = current_pid_and_ticks();

    // 8a. Outer holds `gpu:2` (`gpu0, gpu1`, count = 2):
    //     - Nested `gpu:1` (k = 1 < outer_granted_count = 2) MUST BE REFUSED (exit 77)!
    //     - Nested `gpu:2` (k == outer_granted_count) ALLOWED!
    //     - Nested concrete `gpu0` ALLOWED!
    let g_outer = acquire_ticket(
        &ws,
        &mut conn,
        &["gpu:2".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "outer-gpu2",
    )
    .unwrap()
    .expect("outer gpu:2");
    assert_eq!(g_outer.granted_locks, vec!["gpu0", "gpu1"]);

    let nested_smaller = acquire_ticket(
        &ws,
        &mut conn,
        &["gpu:1".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "nested-gpu1",
    )
    .unwrap();
    assert_eq!(
        nested_smaller.unwrap_err(),
        EXIT_NESTED_REFUSED,
        "claude #8: nested gpu:1 inside outer gpu:2 MUST be refused (exit 77)"
    );

    let nested_exact = acquire_ticket(
        &ws,
        &mut conn,
        &["gpu:2".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "nested-gpu2",
    )
    .unwrap()
    .expect("nested gpu:2 matching outer count must pass through");
    assert_eq!(nested_exact.granted_locks, vec!["gpu0", "gpu1"]);
    assert_eq!(
        nested_exact.env.get("PEERSWARM_GPU_DEVICES").map(String::as_str),
        Some("0,1")
    );
    release_ticket(&mut conn, nested_exact.ticket_seq).unwrap();

    let nested_pin = acquire_ticket(
        &ws,
        &mut conn,
        &["gpu0".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "nested-gpu0",
    )
    .unwrap()
    .expect("nested explicit pin gpu0 inside outer gpu:2 must pass through");
    assert_eq!(nested_pin.granted_locks, vec!["gpu0"]);
    release_ticket(&mut conn, nested_pin.ticket_seq).unwrap();
    release_ticket(&mut conn, g_outer.ticket_seq).unwrap();

    // 8b. Outer holds partial `sparks:2` (`moa, rhea`): nested bare `sparks` (needs ostrich..kiwi)
    //     MUST BE REFUSED (exit 77)!
    let g_s2 = acquire_ticket(
        &ws,
        &mut conn,
        &["sparks:2".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "outer-s2",
    )
    .unwrap()
    .expect("outer sparks:2");
    let nested_bare = acquire_ticket(
        &ws,
        &mut conn,
        &["sparks".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "nested-bare-sparks",
    )
    .unwrap();
    assert_eq!(nested_bare.unwrap_err(), EXIT_NESTED_REFUSED);

    // 8c. `exclusive-hosts`: held `sparks:2` (`moa, rhea`) marks ONLY `moa` and `rhea` in use,
    //     leaving `ostrich, dodo, emu, kiwi` FREE!
    let ex1 = exclusive_hosts(&ws, &mut conn, &ExclusiveHostsOptions::default()).unwrap();
    assert!(ex1.hosts["moa"].in_use);
    assert!(ex1.hosts["rhea"].in_use);
    assert!(!ex1.hosts["ostrich"].in_use);
    assert!(!ex1.hosts["dodo"].in_use);
    assert!(!ex1.hosts["emu"].in_use);
    assert!(!ex1.hosts["kiwi"].in_use);
    assert!(!ex1.unmapped_exclusive);

    // Queue `sparks:2` (4 free > 2 demand) -> free Sparks stay NOT in use!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (301, '[\"sparks:2\"]', 'queued', ?1, ?2, 'claude', 'q-s2', ?3)",
        params![pid, ticks, now_iso()],
    )
    .unwrap();
    let ex2 = exclusive_hosts(&ws, &mut conn, &ExclusiveHostsOptions::default()).unwrap();
    assert!(
        !ex2.hosts["ostrich"].in_use && !ex2.hosts["kiwi"].in_use,
        "queued sparks:2 with 4 free Sparks (4 > 2) must NOT mark free Sparks busy"
    );

    // Queue another `sparks:2` (total feasible demand = 4 >= 4 free) -> eligible Sparks now marked in use!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (302, '[\"sparks:2\"]', 'queued', ?1, ?2, 'codex', 'q-s2b', ?3)",
        params![pid, ticks, now_iso()],
    )
    .unwrap();
    let ex3 = exclusive_hosts(&ws, &mut conn, &ExclusiveHostsOptions::default()).unwrap();
    assert!(
        ex3.hosts["ostrich"].in_use && ex3.hosts["kiwi"].in_use,
        "queued sparks demand (4) >= free Sparks (4) MUST mark eligible Sparks busy"
    );

    // `ignore_tickets` on queued pool tickets drops demand back below free Sparks (2 < 4)!
    let ex3_ign = exclusive_hosts(
        &ws,
        &mut conn,
        &ExclusiveHostsOptions {
            ignore_tickets: vec![302],
            ignore_jobs: Vec::new(),
        },
    )
    .unwrap();
    assert!(
        !ex3_ign.hosts["ostrich"].in_use && !ex3_ign.hosts["kiwi"].in_use,
        "ignoring queued pool ticket #302 must drop demand (2 < 4) so free Sparks are not marked busy"
    );

    // 8d. `watch`: `resource_queue_le:sparks:0` and `resource_queue_le:gpu:0`!
    let w_sparks = crate::watch::add_watch(
        &ws,
        &conn,
        crate::watch::AddWatchInput {
            peer_id: "agy",
            on_predicate: "resource_queue_le:sparks:0",
            intended_item_id: None,
            reason: "wait for sparks queue",
            ttl: Some("60m"),
        },
    )
    .unwrap();
    assert!(
        w_sparks.already_satisfied_note.is_none(),
        "resource_queue_le:sparks:0 must NOT be satisfied while sparks:2 tickets are queued"
    );
    let w_gpu = crate::watch::add_watch(
        &ws,
        &conn,
        crate::watch::AddWatchInput {
            peer_id: "agy",
            on_predicate: "resource_queue_le:gpu:0",
            intended_item_id: None,
            reason: "wait for gpu queue",
            ttl: Some("60m"),
        },
    )
    .unwrap();
    assert!(
        w_gpu.already_satisfied_note.is_some(),
        "resource_queue_le:gpu:0 must be satisfied when 0 gpu tickets are queued"
    );

    // 8e. `schedule`: pool tokens recognized in `gpu_spark_backlog_locks` / `is_gpu_spark_lock`
    //     and `live_hardware_availability`!
    let backlog_locks = crate::schedule::gpu_spark_backlog_locks(&ws);
    assert!(crate::schedule::is_gpu_spark_lock("gpu:1", &backlog_locks));
    assert!(crate::schedule::is_gpu_spark_lock("sparks:2", &backlog_locks));
    assert!(!crate::schedule::is_gpu_spark_lock("build", &backlog_locks));

    let avail = crate::schedule::live_hardware_availability(&ws, &conn);
    assert_eq!(avail.rtx_total, 2);
    assert_eq!(avail.rtx_free, 2);
    assert!(avail.sparks_configured);
    assert!(
        avail.sparks_free_locks.is_empty(),
        "saturated queued sparks demand (4 >= 4) must leave 0 sparks_free_locks, got: {:?}",
        avail.sparks_free_locks
    );

    // Release queued #301 & #302 -> `resource_queue_le:sparks:0` becomes satisfied and Sparks show free!
    release_ticket(&mut conn, 301).unwrap();
    release_ticket(&mut conn, 302).unwrap();
    assert!(
        crate::watch::evaluate_predicate_satisfied_with_ws(Some(&ws), &conn, &w_sparks.watch)
            .is_some(),
        "resource_queue_le:sparks:0 must fire once sparks:2 waiters clear"
    );
    let avail2 = crate::schedule::live_hardware_availability(&ws, &conn);
    assert_eq!(avail2.sparks_free_locks.len(), 4);
    release_ticket(&mut conn, g_s2.ticket_seq).unwrap();

    // 8f. `exclusive_hosts` on 8-Spark RoCE (`kakapo` cap=3):
    //     - 1/3 build slot held on `kakapo` leaves `kakapo` `in_use = false` (shared build host).
    //     - `sparks:8` holding ALL 3/3 slots on `kakapo` marks `kakapo` `in_use = true` (`exclusive_held`)!
    let (_tmp_roce, ws_roce, mut conn_roce) = setup_ws(ROCE_8SPARK_TOML, true);
    let g_kb = acquire_ticket(
        &ws_roce,
        &mut conn_roce,
        &["kakapo".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "kakapo-build-1",
    )
    .unwrap()
    .expect("kakapo build");
    let ex_kb = exclusive_hosts(&ws_roce, &mut conn_roce, &ExclusiveHostsOptions::default()).unwrap();
    assert!(
        !ex_kb.hosts["kakapo"].in_use,
        "single 1/3 build slot on kakapo must leave kakapo not exclusively in use"
    );
    release_ticket(&mut conn_roce, g_kb.ticket_seq).unwrap();

    let g_s8 = acquire_ticket(
        &ws_roce,
        &mut conn_roce,
        &["sparks:8".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "sparks-8-exclusive",
    )
    .unwrap()
    .expect("sparks:8");
    let ex_s8 = exclusive_hosts(&ws_roce, &mut conn_roce, &ExclusiveHostsOptions::default()).unwrap();
    assert!(
        ex_s8.hosts["kakapo"].in_use
            && ex_s8.hosts["kakapo"].reason.as_deref() == Some(crate::exclusive_hosts::REASON_EXCLUSIVE_HELD),
        "sparks:8 holding all 3/3 slots on kakapo must mark kakapo exclusive_held, got: {:?}",
        ex_s8.hosts["kakapo"]
    );
    release_ticket(&mut conn_roce, g_s8.ticket_seq).unwrap();
}

// =========================================================================
// Review #4650 B1: Counting lock with 1 dead-fenced slot still grants
//                  remaining free slots (while exclusive & pool members stay strict)
// =========================================================================
#[test]
fn review4650_b1_counting_lock_with_one_dead_fenced_slot_grants_remaining_free_slots() {
    // 1. Pre-3b (OLD config) `build` (cap=5) with 1 dead-fenced slot [0]:
    //    - Remaining 4 free `build` slots MUST still grant normally!
    //    - `--exclusive` `build` request (needs all 5 slots > 4 remaining) MUST be infeasible/blocked!
    //    - Once all 5 slots are dead-fenced, even 1-slot `build` is infeasible!
    let (_tmp, ws_old, mut conn) = setup_ws(LEGACY_CLUSTER_TOML, false);
    let sib_fenced = LiveSibling::spawn();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, fence_reason, created_at, granted_at)
         VALUES (10, '[\"build\"]', 'held', ?1, ?2, 'agy', 'stuck-build', 'supervisor died during teardown', ?3, ?3)",
        params![sib_fenced.pid, sib_fenced.ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (10, 'build', 0)",
        [],
    )
    .unwrap();

    // Acquire 4 concurrent normal 1-slot `build` leases across independent siblings!
    let sibs: Vec<LiveSibling> = (0..4).map(|_| LiveSibling::spawn()).collect();
    let mut grants = Vec::new();
    for (idx, sib) in sibs.iter().enumerate() {
        let g = acquire_ticket(
            &ws_old,
            &mut conn,
            &["build".into()],
            false,
            false,
            0,
            None,
            false,
            10,
            "codex",
            &format!("normal-build-{idx}"),
        )
        .unwrap()
        .expect("B1: counting lock build (cap=5) with 1 dead-fenced slot must grant remaining free slots");
        assert_eq!(g.slots.get("build").map(Vec::len), Some(1));
        reassign_ticket_to_sibling(&conn, g.ticket_seq, sib);
        grants.push(g);
    }
    // 5th normal build now hits 0 free slots -> times out cleanly with EXIT_WAIT_TIMEOUT.
    let fifth = acquire_ticket(
        &ws_old,
        &mut conn,
        &["build".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "fifth-build",
    )
    .unwrap();
    assert_eq!(fifth.unwrap_err(), EXIT_WAIT_TIMEOUT);

    // Release all 4 normal builds, leaving only the 1 dead-fenced slot [0].
    for g in grants {
        release_ticket(&mut conn, g.ticket_seq).unwrap();
    }

    // `--exclusive` `build` needs all 5 slots (5 - 1 = 4 < 5): infeasible and cannot grant!
    let empty_drains = BTreeMap::new();
    let mut df_one = HashMap::new();
    df_one.insert("build".to_string(), 1usize);
    assert!(
        check_ticket_feasibility(&ws_old, &["build".into()], false, false, &empty_drains, &df_one, &BTreeMap::new())
            .is_ok(),
        "B1: 1-slot build must be feasible with 1/5 slots dead-fenced"
    );
    assert!(
        check_ticket_feasibility(&ws_old, &["build".into()], true, false, &empty_drains, &df_one, &BTreeMap::new())
            .is_err(),
        "B1: exclusive build (needs 5) must be infeasible with 1/5 slots dead-fenced"
    );
    let excl_res = acquire_ticket(
        &ws_old,
        &mut conn,
        &["build".into()],
        true,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "excl-build",
    )
    .unwrap();
    assert_eq!(excl_res.unwrap_err(), EXIT_WAIT_TIMEOUT);

    let mut df_all = HashMap::new();
    df_all.insert("build".to_string(), 5usize);
    assert!(
        check_ticket_feasibility(&ws_old, &["build".into()], false, false, &empty_drains, &df_all, &BTreeMap::new())
            .is_err(),
        "B1: 1-slot build must be infeasible when all 5/5 slots are dead-fenced"
    );
    manual_release(&mut conn, 10, true).unwrap();

    // 2. Allocatable pool member strict rule preserved (`ROCE_8SPARK_TOML` `kakapo`, cap=3):
    //    1 dead-fenced slot on `kakapo` makes `kakapo` INELIGIBLE for `sparks:8` pool allocation
    //    while concrete 1-slot `kakapo` build STILL grants on slot 1!
    let (_tmp_roce, ws_roce, mut conn_roce) = setup_ws(ROCE_8SPARK_TOML, true);
    conn_roce
        .execute(
            "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, fence_reason, created_at, granted_at)
             VALUES (20, '[\"kakapo\"]', 'held', ?1, ?2, 'agy', 'fenced-kakapo', 'container still running', ?3, ?3)",
            params![sib_fenced.pid, sib_fenced.ticks, now_iso()],
        )
        .unwrap();
    conn_roce
        .execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (20, 'kakapo', 0)",
            [],
        )
        .unwrap();

    // Pool `sparks:8` MUST reject as infeasible because `kakapo` has a dead-fenced slot!
    let err_s8 = acquire_ticket(
        &ws_roce,
        &mut conn_roce,
        &["sparks:8".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "s8-fenced-kakapo",
    )
    .unwrap_err()
    .to_string();
    assert!(
        err_s8.contains("infeasible") && err_s8.contains("kakapo dead-fenced"),
        "B1: allocatable pool must keep strict rule (any dead-fenced slot on kakapo => ineligible), got: {err_s8}"
    );
    // Concrete 1-slot `kakapo` build STILL grants on slot 1!
    let g_kb = acquire_ticket(
        &ws_roce,
        &mut conn_roce,
        &["kakapo".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "kakapo-build-slot1",
    )
    .unwrap()
    .expect("B1: concrete 1-slot kakapo build must still grant when only 1/3 slot is dead-fenced");
    assert_eq!(g_kb.slots.get("kakapo"), Some(&vec![1]));
    release_ticket(&mut conn_roce, g_kb.ticket_seq).unwrap();
    manual_release(&mut conn_roce, 20, true).unwrap();
}

// =========================================================================
// Review #4650 B2: Old-config process (`serve` / older `build` waiter) reaping
//                  after Step 3b STILL treats `ostrich..moa` as fail-closed
//                  via `schema_meta['pools_fail_closed_json']`!
// =========================================================================
#[test]
fn review4650_b2_old_config_reaper_keeps_ostrich_and_moa_fail_closed_via_db_meta() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();

    // Load OLD pre-3b config (`ws_old`: no `ostrich..kiwi` definitions, no `fail_closed_teardown` on `moa`).
    std::fs::write(repo.join("peerswarm.toml"), LEGACY_CLUSTER_TOML).unwrap();
    let ws_old = Workspace::load_from_root(repo.clone()).unwrap();
    assert!(!workspace_resource_requires_fail_closed_teardown(&ws_old, "ostrich"));
    assert!(!workspace_resource_requires_fail_closed_teardown(&ws_old, "moa"));

    // Open DB and enable pool mode with NEW config (`ws_new`).
    let mut conn = open_workspace_db(&ws_old).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();

    // Verify `schema_meta['pools_fail_closed_json']` contains `ostrich..moa`, `gpu0`, `gpu1`,
    // `export-mem`, `*-gpu`, and NOT `build` or `kakapo`.
    let fc_set = try_load_db_fail_closed_resources(&conn).unwrap();
    for res in ["ostrich", "dodo", "emu", "kiwi", "rhea", "moa", "gpu0", "gpu1", "export-mem", "kakapo-gpu", "cassowary-gpu"] {
        assert!(fc_set.contains(res), "B2: pools_fail_closed_json must contain {res}, got: {fc_set:?}");
    }
    assert!(!fc_set.contains("build") && !fc_set.contains("kakapo"));

    // Insert 3 dead-PID (`pid = 99_999_999`) held tickets with provisional `'teardown in progress'` fence:
    //   #101 holds `ostrich` (unknown to `ws_old`!),
    //   #102 holds `moa` (no `fail_closed_teardown` flag in `ws_old`!),
    //   #103 holds `build` (CPU-only -> SHOULD be reaped cleanly!).
    for (seq, res) in [(101, "ostrich"), (102, "moa"), (103, "build")] {
        let rj = serde_json::to_string(&vec![res]).unwrap();
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, fence_reason, created_at, granted_at)
             VALUES (?1, ?2, ?2, 'held', 99999999, 1, 'agy', 'dead-sup-td', ?3, ?4, ?4)",
            params![seq, rj, TEARDOWN_IN_PROGRESS_FENCE, now_iso()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, 0)",
            params![seq, res],
        )
        .unwrap();
    }

    // Reap using `ws_old` (simulating long-running pre-3b `peerswarm serve` or old `build` waiter)!
    let reaped = reap_dead_tickets(&ws_old, &mut conn).unwrap();
    assert_eq!(reaped, 1, "B2: only CPU-only 'build' (#103) may be reaped; ostrich & moa must stay fenced!");

    for seq in [101, 102] {
        let (st, reason, alloc_cnt): (String, Option<String>, i64) = conn
            .query_row(
                "SELECT t.state, t.fence_reason, (SELECT COUNT(*) FROM resource_allocations a WHERE a.ticket_seq = t.seq)
                   FROM resource_tickets t WHERE t.seq = ?1",
                params![seq],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(st, "held", "B2: ticket #{seq} must stay held under old-config reaper");
        assert_eq!(
            reason.as_deref(),
            Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE),
            "B2: ticket #{seq} must upgrade to supervisor died during teardown"
        );
        assert_eq!(alloc_cnt, 1, "B2: ticket #{seq} must keep its allocation intact");
    }
    let st_build: String = conn
        .query_row("SELECT state FROM resource_tickets WHERE seq = 103", [], |r| r.get(0))
        .unwrap();
    assert_eq!(st_build, "released");

    // Also verify `retain_local_hardware_on_stop_for_ws` with `ws_old` STILL fences held `rhea`!
    let (live_pid, live_ticks) = current_pid_and_ticks();
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
         VALUES (888, 'b2-old-stop', 'ps-b2-888', 'local', 'agy', '/tmp', '[\"rhea\"]', 'sleep 60', '/tmp/888.log', '/tmp/888.exit', 'running', ?1)",
        params![now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, job_id, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (104, 888, '[\"rhea\"]', '[\"rhea\"]', 'held', ?1, ?2, 'agy', 'b2-rhea', ?3, ?3)",
        params![live_pid, live_ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (104, 'rhea', 0)",
        [],
    )
    .unwrap();
    let fenced_on_stop =
        crate::jobs::retain_local_hardware_on_stop_for_ws(Some(&ws_old), &conn, 888).unwrap();
    assert_eq!(
        fenced_on_stop, 1,
        "B2: old-config retain_local_hardware_on_stop must fence held rhea via pools_fail_closed_json"
    );
}

// =========================================================================
// Review #4650 I1: `pool-mode enable` AND `pool-mode disable` refuse and list
//                  queued `gpu1`/`moa` pool-member tickets (while allowing
//                  non-conflicting held jobs)
// =========================================================================
#[test]
fn review4650_i1_pool_mode_enable_and_disable_refuse_and_list_queued_pool_member_tickets() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), LEGACY_CLUSTER_TOML).unwrap();
    let ws_old = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_old).unwrap();

    // Put migration timestamp & ticks safely in the past so our newly spawned post-v30 siblings
    // pass I2 cleanly and specifically test I1!
    set_meta(&conn, "v30_migrated_at", "2026-01-01T00:00:00Z").unwrap();
    set_meta(&conn, "v30_migrated_ticks", "1").unwrap();

    let sib_held = LiveSibling::spawn();
    let sib_q1 = LiveSibling::spawn();
    let sib_q2 = LiveSibling::spawn();

    // Hold `gpu0` and `moa` (allowed to remain running across enable AND disable!).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (10, '[\"gpu0\",\"moa\"]', 'held', ?1, ?2, 'agy', 'held-non-conflict', '2026-12-25T12:00:00Z', '2026-12-25T12:00:00Z')",
        params![sib_held.pid, sib_held.ticks],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (10, 'gpu0', 0), (10, 'moa', 0)",
        [],
    )
    .unwrap();

    // Queue post-v30 waiters on `gpu1` (#11) and `moa` (#12).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (11, '[\"gpu1\"]', 'queued', ?1, ?2, 'claude', 'q-gpu1', '2026-12-25T12:05:00Z')",
        params![sib_q1.pid, sib_q1.ticks],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (12, '[\"moa\"]', 'queued', ?1, ?2, 'codex', 'q-moa', '2026-12-25T12:06:00Z')",
        params![sib_q2.pid, sib_q2.ticks],
    )
    .unwrap();

    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();

    // `pool-mode enable` MUST refuse and list BOTH #11 (`gpu1`) and #12 (`moa`)!
    let err_en = pool_mode_enable(&ws_new, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_en.contains("#11") && err_en.contains("gpu1") && err_en.contains("#12") && err_en.contains("moa"),
        "I1: pool-mode enable must refuse and list queued gpu1 (#11) & moa (#12), got: {err_en}"
    );

    // Release queued #11 & #12 (keeping held #10 on gpu0+moa running!) -> enable SUCCEEDS!
    release_ticket(&mut conn, 11).unwrap();
    release_ticket(&mut conn, 12).unwrap();
    let out_en = pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();
    assert!(out_en.pools_active && !out_en.refreshed);

    // Now in pool mode, enqueue new waiters on `gpu1` (#21) and `moa` (#22).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (21, '[\"gpu1\"]', 'queued', ?1, ?2, 'claude', 'q-gpu1-post', '2026-12-25T12:10:00Z')",
        params![sib_q1.pid, sib_q1.ticks],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (22, '[\"moa\"]', 'queued', ?1, ?2, 'codex', 'q-moa-post', '2026-12-25T12:11:00Z')",
        params![sib_q2.pid, sib_q2.ticks],
    )
    .unwrap();

    // `pool-mode disable` MUST refuse and list BOTH #21 (`gpu1`) and #22 (`moa`), even when invoked
    // with reverted `ws_old` (via `pools_members_json`)!
    for (label, ws_ref) in [("new-cfg", &ws_new), ("reverted-old-cfg", &ws_old)] {
        let err_dis = pool_mode_disable(ws_ref, &mut conn, "operator")
            .unwrap_err()
            .to_string();
        assert!(
            err_dis.contains("#21") && err_dis.contains("gpu1") && err_dis.contains("#22") && err_dis.contains("moa"),
            "I1 ({label}): pool-mode disable must refuse and list queued gpu1 (#21) & moa (#22), got: {err_dis}"
        );
    }

    // Release queued #21 & #22 (keeping held #10 on gpu0+moa running!) -> disable SUCCEEDS and
    // retains ONLY still-held fail-closed allocations (`gpu0`, `moa`) in `pools_fail_closed_json`
    // until #10 releases (`claude #4651 I2`), dropping unheld `ostrich..kiwi`/`rhea`!
    release_ticket(&mut conn, 21).unwrap();
    release_ticket(&mut conn, 22).unwrap();
    let out_dis = pool_mode_disable(&ws_new, &mut conn, "operator").unwrap();
    assert!(!out_dis.pools_active);
    let retained_fc = try_load_db_fail_closed_resources(&conn).unwrap();
    assert!(
        retained_fc.contains("gpu0")
            && retained_fc.contains("moa")
            && !retained_fc.contains("ostrich")
            && !retained_fc.contains("rhea"),
        "pool-mode disable must retain still-held fail-closed resources (gpu0, moa) and drop unheld ones, got: {retained_fc:?}"
    );
    release_ticket(&mut conn, 10).unwrap();
    // Once #10 releases and `pool-mode disable` runs again, `pools_fail_closed_json` is empty!
    pool_mode_disable(&ws_new, &mut conn, "operator").unwrap();
    assert!(
        try_load_db_fail_closed_resources(&conn).unwrap().is_empty(),
        "pool-mode disable with zero held fail-closed resources must clear pools_fail_closed_json"
    );
}

// =========================================================================
// Review #4650 I2: `pool-mode enable` rejects a queued ticket inserted AFTER
//                  `v30_migrated_at` by a pre-migration process whose
//                  `pid_start_ticks <= v30_migrated_ticks` (and same-second `<=`)
// =========================================================================
#[test]
fn review4650_i2_pool_mode_enable_rejects_pre_v30_process_enqueuing_after_v30_migrated_at() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_new).unwrap();

    // Spawn a live process representing a pre-migration v28 binary (`sib_pre`), then simulate
    // v30 migration completing AT or AFTER `sib_pre` started (`v30_migrated_ticks == sib_pre.ticks`).
    let sib_pre = LiveSibling::spawn();
    set_meta(&conn, "v30_migrated_at", "2026-12-25T10:00:00Z").unwrap();
    set_meta(&conn, "v30_migrated_ticks", &sib_pre.ticks.to_string()).unwrap();

    // 1. Pre-migration process enqueues a non-pool `build` ticket STRICTLY AFTER `v30_migrated_at`!
    //    `created_at > v30_migrated_at`, BUT `pid_start_ticks <= v30_migrated_ticks` -> MUST REJECT!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (41, '[\"build\"]', 'queued', ?1, ?2, 'claude', 'pre-v30-late-enqueue', '2026-12-25T12:00:00Z')",
        params![sib_pre.pid, sib_pre.ticks],
    )
    .unwrap();
    let err_ticks = pool_mode_enable(&ws_new, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_ticks.contains("#41") && err_ticks.contains("pre-v30 queued"),
        "I2: queued ticket from pre-v30 process (pid_start_ticks <= v30_migrated_ticks) enqueued after v30_migrated_at MUST be refused, got: {err_ticks}"
    );
    release_ticket(&mut conn, 41).unwrap();

    // 2. Same-second `created_at == v30_migrated_at` (even with fresher ticks) -> MUST REJECT (`<=`)!
    // Sleep 20ms so a newly spawned child has strictly greater start_ticks than `sib_pre.ticks`.
    thread::sleep(Duration::from_millis(25));
    let sib_post = LiveSibling::spawn();
    assert!(sib_post.ticks > sib_pre.ticks);
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (42, '[\"build\"]', 'queued', ?1, ?2, 'codex', 'same-second', '2026-12-25T10:00:00Z')",
        params![sib_post.pid, sib_post.ticks],
    )
    .unwrap();
    let err_same_sec = pool_mode_enable(&ws_new, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_same_sec.contains("#42") && err_same_sec.contains("pre-v30 queued"),
        "I2: queued ticket at exact same second as v30_migrated_at MUST be refused, got: {err_same_sec}"
    );
    release_ticket(&mut conn, 42).unwrap();

    // 3. Contrast: genuinely post-v30 non-pool `build` waiter (`created_at > v30_migrated_at` AND
    //    `pid_start_ticks > v30_migrated_ticks`) IS allowed by `pool-mode enable`!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (43, '[\"build\"]', 'queued', ?1, ?2, 'codex', 'post-v30-build', '2026-12-25T12:00:00Z')",
        params![sib_post.pid, sib_post.ticks],
    )
    .unwrap();
    let ok_en = pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();
    assert!(ok_en.pools_active);
    release_ticket(&mut conn, 43).unwrap();
}

// =========================================================================
// Review #4650 M4: Refreshing `pools_members_json` / `pools_fail_closed_json`
//                  when adding `kakapo`/`cassowary` on RoCE while already active
// =========================================================================
#[test]
fn review4650_m4_pool_mode_refresh_updates_members_and_fail_closed_meta_for_roce_expansion() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_6 = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_6).unwrap();

    let first = pool_mode_enable(&ws_6, &mut conn, &[], "operator").unwrap();
    assert!(first.pools_active && !first.refreshed);
    let members_before: Vec<String> = serde_json::from_str(
        &get_meta(&conn, "pools_members_json").expect("pools_members_json written"),
    )
    .unwrap();
    assert!(!members_before.contains(&"kakapo".to_string()));
    assert!(!members_before.contains(&"cassowary".to_string()));

    // Upgrade `peerswarm.toml` to 8-Spark RoCE (adding `kakapo`, `cassowary`, + companions).
    std::fs::write(repo.join("peerswarm.toml"), ROCE_8SPARK_TOML).unwrap();
    let ws_8 = Workspace::load_from_root(repo.clone()).unwrap();

    let sib_q = LiveSibling::spawn();
    let sib_h = LiveSibling::spawn();
    // Hold an existing `kakapo` build (allowed!) AND queue a waiter on newly added `kakapo` (#60).
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (59, '[\"kakapo\"]', '[\"kakapo\"]', 'held', ?1, ?2, 'agy', 'held-kakapo', ?3, ?3)",
        params![sib_h.pid, sib_h.ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (59, 'kakapo', 0)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (60, '[\"kakapo\"]', 'queued', ?1, ?2, 'claude', 'queued-kakapo', ?3)",
        params![sib_q.pid, sib_q.ticks, now_iso()],
    )
    .unwrap();

    // Refresh MUST refuse while a queued ticket touches newly-added member `kakapo`!
    let err_ref = pool_mode_enable(&ws_8, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_ref.contains("#60") && err_ref.contains("kakapo"),
        "M4: pool-mode refresh must refuse queued ticket touching newly added member kakapo, got: {err_ref}"
    );
    release_ticket(&mut conn, 60).unwrap();

    // Keep an unrelated already-pool-mode queued `gpu:1` waiter (#61) AND held `kakapo` (#59):
    // refresh MUST succeed atomically and update `pools_members_json` + `pools_fail_closed_json`!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (61, '[\"gpu:1\"]', 'queued', ?1, ?2, 'codex', 'queued-gpu1-pool', ?3)",
        params![sib_q.pid, sib_q.ticks, now_iso()],
    )
    .unwrap();
    let refreshed = pool_mode_enable(
        &ws_8,
        &mut conn,
        &[("rhea".into(), "roce-check".into())],
        "operator",
    )
    .unwrap();
    assert!(refreshed.pools_active && refreshed.refreshed);
    assert_eq!(refreshed.drains_applied.len(), 1);
    let members_after: Vec<String> = serde_json::from_str(
        &get_meta(&conn, "pools_members_json").expect("pools_members_json refreshed"),
    )
    .unwrap();
    for m in ["kakapo", "cassowary", "kakapo-gpu", "cassowary-gpu"] {
        assert!(
            members_after.contains(&m.to_string()),
            "M4: refreshed pools_members_json must include {m}, got: {members_after:?}"
        );
    }
    let fc_after = try_load_db_fail_closed_resources(&conn).unwrap();
    assert!(fc_after.contains("kakapo-gpu") && fc_after.contains("cassowary-gpu") && fc_after.contains("moa"));
    assert!(!fc_after.contains("kakapo") && !fc_after.contains("cassowary"));
    release_ticket(&mut conn, 59).unwrap();
    release_ticket(&mut conn, 61).unwrap();
}

// =========================================================================
// Review #4651 I1: Smooth live 3b switch:
//   (1) New-config caller waits on `pools_active == '0'` (inserting 0 tickets
//       while waiting) and succeeds as soon as `pool-mode enable` flips `'1'`
//       (or exits 75 when `--wait` expires).
//   (2) Nested requests on named locks, bare `sparks`, and matched `<pool>:k`
//       inside an already-held lease pass cleanly across the mode transition
//       in BOTH directions without hitting the mode fence or SQLite triggers!
// =========================================================================
#[test]
fn review4651_i1_new_config_waits_for_pool_mode_enable_and_nested_passes_across_mode_switch() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();

    // Start in legacy mode (`ws_old`, `pools_active == '0'`), then edit `peerswarm.toml` to Step 3b
    // (`ws_new`) while DB is still `pools_active == '0'`.
    std::fs::write(repo.join("peerswarm.toml"), LEGACY_CLUSTER_TOML).unwrap();
    let ws_old = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_old).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));

    // 1. Single-shot (`wait_secs = 0`) new-config caller while `pools_active == '0'` times out
    //    cleanly with EXIT_WAIT_TIMEOUT (75) and inserts 0 ticket rows.
    let zero_wait = acquire_ticket(
        &ws_new,
        &mut conn,
        &["gpu:1".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "wait0-pre-enable",
    )
    .unwrap();
    assert_eq!(zero_wait.unwrap_err(), EXIT_WAIT_TIMEOUT);
    let pre_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(pre_rows, 0);

    // 2. Nested pass-through Direction A (`pools_active == '0'`, outer holds legacy `sparks` + `gpu0`,
    //    inner process uses NEW config `ws_new`):
    let g_outer_leg = acquire_ticket(
        &ws_old,
        &mut conn,
        &["sparks".into(), "gpu0".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "outer-legacy-sparks-gpu0",
    )
    .unwrap()
    .expect("outer legacy sparks+gpu0");

    // Inner `ws_new` requests `gpu0`, `ostrich`, bare `sparks`, `gpu:1`, and `sparks:4` -> ALL pass!
    for (req, expect_locks_held, expect_granted) in [
        (vec!["gpu0".to_string()], vec!["gpu0"], vec!["gpu0"]),
        (vec!["ostrich".to_string()], vec!["ostrich"], vec!["ostrich"]),
        (
            vec!["sparks".to_string()],
            vec!["sparks"],
            vec!["ostrich", "dodo", "emu", "kiwi"],
        ),
        (vec!["gpu:1".to_string()], vec!["gpu0"], vec!["gpu0"]),
        (
            vec!["sparks:4".to_string()],
            vec!["ostrich", "dodo", "emu", "kiwi"],
            vec!["ostrich", "dodo", "emu", "kiwi"],
        ),
    ] {
        let g_in = acquire_ticket(
            &ws_new,
            &mut conn,
            &req,
            false,
            false,
            0,
            None,
            false,
            10,
            "agy",
            "inner-new-under-legacy",
        )
        .unwrap()
        .unwrap_or_else(|code| panic!("I1 nested ws_new {req:?} under legacy outer failed with exit {code}"));
        assert!(g_in.slots.is_empty(), "nested grant for {req:?} must take 0 new slots");
        assert_eq!(g_in.locks_held, expect_locks_held, "locks_held for {req:?}");
        assert_eq!(g_in.granted_locks, expect_granted, "granted_locks for {req:?}");
        release_ticket(&mut conn, g_in.ticket_seq).unwrap();
    }

    // Inner `ws_new` requesting unheld `gpu1` or sub-pool `sparks:2` is STILL refused (exit 77)!
    for bad_req in [vec!["gpu1".to_string()], vec!["sparks:2".to_string()]] {
        let res = acquire_ticket(
            &ws_new,
            &mut conn,
            &bad_req,
            false,
            false,
            0,
            None,
            false,
            10,
            "agy",
            "inner-bad-under-legacy",
        )
        .unwrap();
        assert_eq!(
            res.unwrap_err(),
            EXIT_NESTED_REFUSED,
            "I1 nested {bad_req:?} must still be refused with EXIT_NESTED_REFUSED"
        );
    }
    release_ticket(&mut conn, g_outer_leg.ticket_seq).unwrap();

    // 3. Blocking new-config caller (`wait_secs = 5`) waiting on `pools_active == '0'` inserts ZERO
    //    tickets while waiting, then acquires cleanly the instant `pool-mode enable` flips `'1'`!
    let ws_waiter = Workspace::load_from_root(repo.clone()).unwrap();
    let waiter = thread::spawn(move || {
        let mut wconn = open_workspace_db(&ws_waiter).unwrap();
        let g = acquire_ticket(
            &ws_waiter,
            &mut wconn,
            &["gpu:1".into()],
            false,
            false,
            5,
            None,
            false,
            10,
            "codex",
            "wait-for-enable",
        )
        .unwrap()
        .expect("waiting new-config caller must grant once pool-mode enable flips pools_active=1");
        let granted = g.granted_locks.clone();
        release_ticket(&mut wconn, g.ticket_seq).unwrap();
        granted
    });

    // Give the waiter thread 350ms (> 1 retry sleep) to confirm it is genuinely waiting with 0 queued rows!
    thread::sleep(Duration::from_millis(350));
    let queued_while_waiting: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resource_tickets WHERE state = 'queued' AND command = 'wait-for-enable'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        queued_while_waiting, 0,
        "I1: waiting new-config caller must NOT insert a ticket while pools_active == 0"
    );

    // Flip `pools_active = '1'` cleanly (no queued conflict from the waiting thread!).
    pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();
    let waiter_granted = waiter.join().expect("waiter thread completed cleanly");
    assert_eq!(waiter_granted, vec!["gpu0".to_string()]);

    // 4. Nested pass-through Direction B (`pools_active == '1'`, outer holds pool-mode
    //    `gpu0 + ostrich..kiwi`, inner process uses OLD pre-3b config `ws_old`):
    let g_outer_pool = acquire_ticket(
        &ws_new,
        &mut conn,
        &["gpu0".into(), "sparks".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "agy",
        "outer-pool-gpu0-sparks",
    )
    .unwrap()
    .expect("outer pool gpu0 + expanded legacy sparks");

    let g_in_old_gpu = acquire_ticket(
        &ws_old,
        &mut conn,
        &["gpu0".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "inner-old-gpu0",
    )
    .unwrap()
    .expect("I1: nested old-config gpu0 inside held pool lease must pass across mode switch");
    assert!(g_in_old_gpu.slots.is_empty());
    assert_eq!(g_in_old_gpu.locks_held, vec!["gpu0".to_string()]);
    release_ticket(&mut conn, g_in_old_gpu.ticket_seq).unwrap();

    let g_in_old_sparks = acquire_ticket(
        &ws_old,
        &mut conn,
        &["sparks".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "inner-old-sparks",
    )
    .unwrap()
    .expect("I1: nested old-config bare 'sparks' inside held ostrich..kiwi must pass without tripping trigger");
    assert!(g_in_old_sparks.slots.is_empty());
    assert_eq!(g_in_old_sparks.locks_held, vec!["sparks".to_string()]);
    let mut old_granted_sorted = g_in_old_sparks.granted_locks.clone();
    old_granted_sorted.sort();
    assert_eq!(
        old_granted_sorted,
        vec![
            "dodo".to_string(),
            "emu".to_string(),
            "kiwi".to_string(),
            "ostrich".to_string()
        ]
    );
    release_ticket(&mut conn, g_in_old_sparks.ticket_seq).unwrap();

    // Unheld `gpu1` under old config is still refused with EXIT_NESTED_REFUSED (77)!
    let bad_old = acquire_ticket(
        &ws_old,
        &mut conn,
        &["gpu1".into()],
        false,
        false,
        0,
        None,
        false,
        10,
        "agy",
        "inner-old-bad-gpu1",
    )
    .unwrap();
    assert_eq!(bad_old.unwrap_err(), EXIT_NESTED_REFUSED);
    release_ticket(&mut conn, g_outer_pool.ticket_seq).unwrap();
}

// =========================================================================
// Review #4651 I2: Harden `pool-mode sync`:
//   (1) Refuses when `pools_active == '0'` (never re-enables after rollback).
//   (2) Removing a held member (`moa`) retains `moa` in `pools_fail_closed_json`
//       until its allocation is released.
//   (3) Changing `sparks` membership refuses and lists queued `sparks:1`
//       tickets (while leaving unrelated unchanged-pool `gpu:1` waiters alone).
// =========================================================================
#[test]
fn review4651_i2_pool_mode_sync_hardening_guards_held_fail_closed_and_queued_pool_counts() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_6 = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_6).unwrap();

    // 1. Before enable AND after rollback (`pools_active == '0'`), `pool_mode_sync` MUST refuse!
    let err_sync_off = pool_mode_sync(&ws_6, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_sync_off.contains("pools_active=0"),
        "I2: pool-mode sync must refuse when pools_active=0, got: {err_sync_off}"
    );
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));

    pool_mode_enable(&ws_6, &mut conn, &[], "operator").unwrap();
    pool_mode_disable(&ws_6, &mut conn, "operator").unwrap();
    let err_sync_after_rollback = pool_mode_sync(&ws_6, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_sync_after_rollback.contains("pools_active=0"),
        "I2: pool-mode sync must NEVER re-enable pools after rollback, got: {err_sync_after_rollback}"
    );
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));

    // Re-enable cleanly.
    pool_mode_enable(&ws_6, &mut conn, &[], "operator").unwrap();

    // 2. Changing `sparks` membership (adding kakapo/cassowary) MUST refuse and list a queued
    //    `sparks:1` ticket (#71) while allowing an unrelated queued `gpu:1` ticket (#72)!
    let sib_q1 = LiveSibling::spawn();
    let sib_q2 = LiveSibling::spawn();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (71, '[\"sparks:1\"]', 'queued', ?1, ?2, 'claude', 'queued-sparks1', ?3)",
        params![sib_q1.pid, sib_q1.ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (72, '[\"gpu:1\"]', 'queued', ?1, ?2, 'codex', 'queued-gpu1', ?3)",
        params![sib_q2.pid, sib_q2.ticks, now_iso()],
    )
    .unwrap();

    std::fs::write(repo.join("peerswarm.toml"), ROCE_8SPARK_TOML).unwrap();
    let ws_8 = Workspace::load_from_root(repo.clone()).unwrap();
    let err_q_sparks = pool_mode_sync(&ws_8, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_q_sparks.contains("#71") && err_q_sparks.contains("sparks:1") && !err_q_sparks.contains("#72"),
        "I2: pool-mode sync changing sparks membership must refuse queued sparks:1 (#71) and not unrelated gpu:1 (#72), got: {err_q_sparks}"
    );
    release_ticket(&mut conn, 71).unwrap();

    // With only unchanged-pool `gpu:1` (#72) queued, `pool_mode_sync` succeeds!
    let sync_8 = pool_mode_sync(&ws_8, &mut conn, &[], "operator").unwrap();
    assert!(sync_8.pools_active && sync_8.refreshed);
    release_ticket(&mut conn, 72).unwrap();

    // 3. Removing a HELD member (`moa`) from `sparks` (and setting `moa.fail_closed_teardown = false`)
    //    MUST retain `"moa"` in `pools_fail_closed_json` until `moa`'s allocation is released!
    let sib_moa = LiveSibling::spawn();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
         VALUES (73, '[\"moa\"]', '[\"moa\"]', 'held', ?1, ?2, 'agy', 'held-moa-leaving-pool', ?3, ?3)",
        params![sib_moa.pid, sib_moa.ticks, now_iso()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (73, 'moa', 0)",
        [],
    )
    .unwrap();

    let toml_without_moa = POOL_CLUSTER_TOML
        .replace(
            "members = [\"moa\", \"rhea\", \"kiwi\", \"emu\", \"dodo\", \"ostrich\"]",
            "members = [\"rhea\", \"kiwi\", \"emu\", \"dodo\", \"ostrich\"]",
        )
        .replace(
            "[resources.definitions.moa]\ncapacity = 1\nssh_host = \"moa\"\nfail_closed_teardown = true",
            "[resources.definitions.moa]\ncapacity = 1\nssh_host = \"moa\"\nfail_closed_teardown = false",
        );
    assert!(
        toml_without_moa.contains("fail_closed_teardown = false"),
        "test fixture must flip moa fail_closed_teardown to false"
    );
    std::fs::write(repo.join("peerswarm.toml"), &toml_without_moa).unwrap();
    let ws_no_moa = Workspace::load_from_root(repo.clone()).unwrap();
    assert!(
        !ws_no_moa.config.resources.pools["sparks"]
            .members
            .iter()
            .any(|m| m == "moa"),
        "test fixture must actually remove moa from sparks pool members"
    );
    assert!(!workspace_resource_requires_fail_closed_teardown(&ws_no_moa, "moa"));

    // Also confirm a queued `sparks:1` ticket blocks removal of `moa` from `sparks`!
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (74, '[\"sparks:1\"]', 'queued', ?1, ?2, 'claude', 'queued-sparks1-rm', ?3)",
        params![sib_q1.pid, sib_q1.ticks, now_iso()],
    )
    .unwrap();
    let err_rm_q = pool_mode_sync(&ws_no_moa, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_rm_q.contains("#74") && err_rm_q.contains("sparks:1"),
        "I2: pool-mode sync removing moa must refuse queued sparks:1 (#74), got: {err_rm_q}"
    );
    release_ticket(&mut conn, 74).unwrap();

    // Now sync while `moa` (#73) is still HELD -> `"moa"` MUST stay in `pools_fail_closed_json`!
    pool_mode_sync(&ws_no_moa, &mut conn, &[], "operator").unwrap();
    let fc_while_held = try_load_db_fail_closed_resources(&conn).unwrap();
    assert!(
        fc_while_held.contains("moa"),
        "I2: pool-mode sync removing held moa must retain 'moa' in pools_fail_closed_json until released, got: {fc_while_held:?}"
    );
    assert!(resource_requires_fail_closed_teardown_with_policy(
        &ws_no_moa,
        &load_db_fail_closed_policy(&conn),
        "moa"
    ));

    // Once `moa` (#73) is released and `pool_mode_sync` runs again, `"moa"` is dropped cleanly!
    release_ticket(&mut conn, 73).unwrap();
    pool_mode_sync(&ws_no_moa, &mut conn, &[], "operator").unwrap();
    let fc_after_release = try_load_db_fail_closed_resources(&conn).unwrap();
    assert!(
        !fc_after_release.contains("moa"),
        "I2: after moa releases, pool-mode sync should drop moa from pools_fail_closed_json, got: {fc_after_release:?}"
    );
}

// =========================================================================
// Review #4651 M3: Boot ID guard across reboots (`v30_migrated_boot_id`)
// =========================================================================
#[test]
fn review4651_m3_boot_id_change_skips_stale_pre_reboot_ticks_check() {
    let Some(cur_boot) = crate::proc_util::current_boot_id() else {
        // Non-Linux environment without /proc/sys/kernel/random/boot_id.
        return;
    };
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_new).unwrap();

    // Simulate a previous boot whose `v30_migrated_ticks` was much higher than the current boot's
    // uptime ticks (e.g. a long-running host that rebooted after migrating to v30).
    let sib = LiveSibling::spawn();
    let huge_prev_boot_ticks = sib.ticks.saturating_add(1_000_000_000);
    set_meta(&conn, "v30_migrated_at", "2026-01-01T00:00:00Z").unwrap();
    set_meta(&conn, "v30_migrated_ticks", &huge_prev_boot_ticks.to_string()).unwrap();
    set_meta(&conn, "v30_migrated_boot_id", &cur_boot).unwrap();

    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
         VALUES (81, '[\"build\"]', 'queued', ?1, ?2, 'codex', 'post-reboot-build', '2026-12-25T12:00:00Z')",
        params![sib.pid, sib.ticks],
    )
    .unwrap();

    // Same boot_id: `sib.ticks <= huge_prev_boot_ticks` MUST still refuse!
    let err_same_boot = pool_mode_enable(&ws_new, &mut conn, &[], "operator")
        .unwrap_err()
        .to_string();
    assert!(
        err_same_boot.contains("#81") && err_same_boot.contains("pre-v30 queued"),
        "M3: same boot_id must enforce pid_start_ticks <= v30_migrated_ticks, got: {err_same_boot}"
    );

    // Different boot_id (host rebooted since v30 migration): all pre-migration processes are dead,
    // so the cross-boot tick comparison is skipped and `pool-mode enable` SUCCEEDS!
    set_meta(
        &conn,
        "v30_migrated_boot_id",
        "00000000-0000-0000-0000-000000000000",
    )
    .unwrap();
    let ok = pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();
    assert!(ok.pools_active);
    release_ticket(&mut conn, 81).unwrap();
}

// =========================================================================
// Review #4651 M4: Corrupt `schema_meta['pools_fail_closed_json']` fails
//                  closed (`FailClosedAll`) instead of silently returning empty
// =========================================================================
#[test]
fn review4651_m4_corrupt_pools_fail_closed_json_fails_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), LEGACY_CLUSTER_TOML).unwrap();
    let ws_old = Workspace::load_from_root(repo.clone()).unwrap();
    let mut conn = open_workspace_db(&ws_old).unwrap();

    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();

    // Corrupt `pools_fail_closed_json` in SQLite.
    set_meta(&conn, "pools_fail_closed_json", "{corrupt-not-json").unwrap();

    assert!(
        try_load_db_fail_closed_resources(&conn).is_err(),
        "M4: try_load_db_fail_closed_resources must return Err on corrupt JSON"
    );
    let policy = load_db_fail_closed_policy(&conn);
    assert!(
        policy.as_explicit().is_none(),
        "M4: corrupt pools_fail_closed_json must yield FailClosedAll"
    );
    assert!(policy.matches("moa") && policy.matches("ostrich") && policy.matches("build"));
    assert!(resource_requires_fail_closed_teardown_with_policy(&ws_old, &policy, "moa"));
    assert!(resource_requires_fail_closed_teardown_with_policy(&ws_old, &policy, "build"));

    // Dead-supervisor provisional-teardown tickets MUST NOT be reaped when policy is corrupt!
    for (seq, res) in [(91, "moa"), (92, "build")] {
        let rj = serde_json::to_string(&vec![res]).unwrap();
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, fence_reason, created_at, granted_at)
             VALUES (?1, ?2, ?2, 'held', 99999999, 1, 'agy', 'corrupt-meta-td', ?3, ?4, ?4)",
            params![seq, rj, TEARDOWN_IN_PROGRESS_FENCE, now_iso()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, 0)",
            params![seq, res],
        )
        .unwrap();
    }
    let reaped = reap_dead_tickets(&ws_old, &mut conn).unwrap();
    assert_eq!(
        reaped, 0,
        "M4: corrupt pools_fail_closed_json must fail closed and refuse to reap dead-supervisor teardown tickets"
    );
    for seq in [91, 92] {
        let (st, reason): (String, Option<String>) = conn
            .query_row(
                "SELECT state, fence_reason FROM resource_tickets WHERE seq = ?1",
                params![seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(st, "held");
        assert_eq!(reason.as_deref(), Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE));
    }

    // Strict admin mutations (`pool_mode_sync` / `pool_mode_disable`) also surface the corrupt JSON
    // error instead of silently discarding previously retained fail-closed names.
    assert!(pool_mode_sync(&ws_new, &mut conn, &[], "operator").is_err());
    manual_release(&mut conn, 91, true).unwrap();
    manual_release(&mut conn, 92, true).unwrap();
    assert!(pool_mode_disable(&ws_new, &mut conn, "operator").is_err());
}

// =========================================================================
// Review #4651 B2 teardown test: Old-config (`ws_old`) teardown path on
//   `moa` (no `fail_closed_teardown` flag in old config) and `ostrich`
//   (absent from old config) MUST fail closed via `pools_fail_closed_json`
//   both when Docker is unreachable AND on remote SIGKILL!
// =========================================================================
#[test]
fn review4651_b2_old_config_teardown_on_moa_and_ostrich_fails_closed_when_docker_unreachable_and_on_sigkill() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();

    // Load OLD pre-3b config (`ws_old`: no `ostrich` definition, no `fail_closed_teardown` on `moa`).
    std::fs::write(repo.join("peerswarm.toml"), LEGACY_CLUSTER_TOML).unwrap();
    let ws_old = Workspace::load_from_root(repo.clone()).unwrap();
    assert!(!workspace_resource_requires_fail_closed_teardown(&ws_old, "moa"));
    assert!(!workspace_resource_requires_fail_closed_teardown(&ws_old, "ostrich"));

    // Open DB and enable pool mode with NEW Step 3b config (`ws_new`).
    let mut conn = open_workspace_db(&ws_old).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    pool_mode_enable(&ws_new, &mut conn, &[], "operator").unwrap();

    // Prepare two mock tool dirs:
    //   1) `tools_docker_down`: `docker` exits 1 (Docker daemon unreachable).
    //   2) `tools_docker_ok`: `docker` exits 0 (empty container list, clean local check).
    let bin_down = tmp.path().join("mock-bin-down");
    let bin_ok = tmp.path().join("mock-bin-ok");
    std::fs::create_dir_all(&bin_down).unwrap();
    std::fs::create_dir_all(&bin_ok).unwrap();
    std::fs::write(bin_down.join("docker"), "#!/usr/bin/env bash\nexit 1\n").unwrap();
    std::fs::write(bin_ok.join("docker"), "#!/usr/bin/env bash\nexit 0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(bin_down.join("docker"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        std::fs::set_permissions(bin_ok.join("docker"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
    }
    let tools_docker_down = TeardownTools::with_mock_dir(&bin_down, tmp.path().join("proc-empty"));
    let tools_docker_ok = TeardownTools::with_mock_dir(&bin_ok, tmp.path().join("proc-empty"));

    // Acquire held `moa` and `ostrich` tickets in pool mode, then run teardown verification using
    // OLD pre-3b `ws_old`!
    for res_name in ["moa", "ostrich"] {
        let grant = acquire_ticket(
            &ws_new,
            &mut conn,
            &[res_name.into()],
            false,
            false,
            5,
            None,
            false,
            10,
            "agy",
            &format!("b2-td-{res_name}"),
        )
        .unwrap()
        .unwrap_or_else(|c| panic!("acquire {res_name} failed with {c}"));

        // (a) Docker unreachable (`overran: true`, `escalated_sigkill: false`) under `ws_old`:
        //     MUST fail closed so the caller fences `moa`/`ostrich` instead of releasing it!
        let err_docker = verify_and_stop_workload_teardown_with_tools(
            &ws_old,
            &conn,
            &TeardownContext {
                ticket_seq: grant.ticket_seq,
                owner_pid: grant.pid,
                resources: &grant.resources,
                allocated_slots: &grant.slots,
                container: None,
                container_binding: None,
                retired_containers: &[],
                has_pending_partial_release: false,
                pending_partial_drop_resources: &[],
                escalated_sigkill: false,
                overran: true,
                signaled: false,
                verify_deadline: Instant::now() + Duration::from_secs(2),
            },
            &tools_docker_down,
        )
        .unwrap_err();
        assert!(
            !err_docker.is_empty(),
            "B2: old-config teardown on {res_name} with unreachable docker must return Err (fail closed)"
        );

        // (b) SIGKILL (`escalated_sigkill: true`) under `ws_old` even when local docker succeeds:
        //     MUST fail closed as a remote fail-closed resource!
        let err_sigkill = verify_and_stop_workload_teardown_with_tools(
            &ws_old,
            &conn,
            &TeardownContext {
                ticket_seq: grant.ticket_seq,
                owner_pid: grant.pid,
                resources: &grant.resources,
                allocated_slots: &grant.slots,
                container: None,
                container_binding: None,
                retired_containers: &[],
                has_pending_partial_release: false,
                pending_partial_drop_resources: &[],
                escalated_sigkill: true,
                overran: true,
                signaled: false,
                verify_deadline: Instant::now() + Duration::from_secs(2),
            },
            &tools_docker_ok,
        )
        .unwrap_err();
        assert!(
            err_sigkill.contains("remote fail-closed") && err_sigkill.contains(res_name),
            "B2: old-config SIGKILL teardown on {res_name} must fail closed, got: {err_sigkill}"
        );

        release_ticket(&mut conn, grant.ticket_seq).unwrap();
    }

    // Contrast: CPU-only `build` under `ws_old` with unreachable docker STILL passes cleanly!
    let g_build = acquire_ticket(
        &ws_old,
        &mut conn,
        &["build".into()],
        false,
        false,
        5,
        None,
        false,
        10,
        "codex",
        "b2-td-build",
    )
    .unwrap()
    .expect("acquire build under ws_old");
    verify_and_stop_workload_teardown_with_tools(
        &ws_old,
        &conn,
        &TeardownContext {
            ticket_seq: g_build.ticket_seq,
            owner_pid: g_build.pid,
            resources: &g_build.resources,
            allocated_slots: &g_build.slots,
            container: None,
            container_binding: None,
            retired_containers: &[],
            has_pending_partial_release: false,
            pending_partial_drop_resources: &[],
            escalated_sigkill: false,
            overran: true,
            signaled: false,
            verify_deadline: Instant::now() + Duration::from_secs(2),
        },
        &tools_docker_down,
    )
    .expect("B2 contrast: non-fail-closed build under ws_old must still pass when docker is unreachable");
    release_ticket(&mut conn, g_build.ticket_seq).unwrap();
}

// =========================================================================
// Review #4658 I1: Aborting Step 3b (restoring old pre-3b `peerswarm.toml`)
//   while callers are waiting in `WaitForEnable` (`new_config && pools_active=0`):
//   - Concrete callers (`gpu0`, bare `sparks`) reload the restored legacy
//     config within ~0.5-1s, enqueue, and grant immediately (no 24h hang!).
//   - Counted pool callers (`gpu:1`) fail cleanly right away instead of
//     hanging until `--wait` expires!
// =========================================================================
#[test]
fn review4658_wait_for_enable_reloads_reverted_config_on_abort_for_concrete_and_pool_requests() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();

    // Start in legacy DB mode (`pools_active == '0'`) with Step 3b config (`POOL_CLUSTER_TOML`)
    // written on disk before `pool-mode enable`.
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let ws_new = Workspace::load_from_root(repo.clone()).unwrap();
    let conn = open_workspace_db(&ws_new).unwrap();
    assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));
    assert!(ws_new.config_pools_active());

    let started = Instant::now();
    // Phase 1: `gpu0` (concrete) + `gpu:1` (counted pool) wait concurrently in `WaitForEnable`.
    // (`gpu:1` errors immediately on re-parse after revert without entering nesting/enqueue.)
    let ws_gpu0 = ws_new.clone();
    let t_gpu0 = thread::spawn(move || {
        let mut c = open_workspace_db(&ws_gpu0).unwrap();
        let grant = acquire_ticket(
            &ws_gpu0,
            &mut c,
            &["gpu0".into()],
            false,
            false,
            10,
            None,
            false,
            10,
            "agy",
            "abort3b-gpu0",
        )
        .unwrap()
        .expect("gpu0 waiter must grant cleanly after Step 3b abort restores legacy peerswarm.toml");
        let locks = grant.granted_locks.clone();
        release_ticket(&mut c, grant.ticket_seq).unwrap();
        locks
    });

    let ws_pool = ws_new.clone();
    let t_pool = thread::spawn(move || {
        let mut c = open_workspace_db(&ws_pool).unwrap();
        acquire_ticket(
            &ws_pool,
            &mut c,
            &["gpu:1".into()],
            false,
            false,
            10,
            None,
            false,
            10,
            "codex",
            "abort3b-gpu1-pool",
        )
    });

    // Wait 350ms to ensure both threads have entered read-only `WaitForEnable` with 0 tickets.
    thread::sleep(Duration::from_millis(350));
    let queued_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        queued_cnt, 0,
        "review #4658: WaitForEnable callers must not insert rows while waiting"
    );

    // Operator aborts Step 3b and restores the old pre-3b `peerswarm.toml` atomically!
    let tmp_cfg = repo.join("peerswarm.toml.rollback");
    std::fs::write(&tmp_cfg, LEGACY_CLUSTER_TOML).unwrap();
    std::fs::rename(&tmp_cfg, repo.join("peerswarm.toml")).unwrap();

    let gpu0_locks = t_gpu0.join().expect("gpu0 thread panicked");
    let pool_res = t_pool.join().expect("gpu:1 thread panicked");
    let elapsed = started.elapsed();

    assert_eq!(gpu0_locks, vec!["gpu0".to_string()]);
    let pool_err = pool_res
        .expect_err("gpu:1 waiter must fail cleanly right away once legacy config is restored")
        .to_string();
    assert!(
        pool_err.contains("unknown allocatable resource pool") && pool_err.contains("gpu:1"),
        "expected unknown allocatable pool error for gpu:1 after abort, got: {pool_err}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "waiters must recover promptly after config revert (took {elapsed:?}, wait_secs=10)"
    );

    // Phase 2: Bare `sparks` waiting under `ws_new` also re-parses as legacy `"sparks"` and
    // grants immediately once Step 3b is aborted and `LEGACY_CLUSTER_TOML` is restored!
    std::fs::write(repo.join("peerswarm.toml"), POOL_CLUSTER_TOML).unwrap();
    let started2 = Instant::now();
    let ws_sparks = Workspace::load_from_root(repo.clone()).unwrap();
    let t_sparks = thread::spawn(move || {
        let mut c = open_workspace_db(&ws_sparks).unwrap();
        let grant = acquire_ticket(
            &ws_sparks,
            &mut c,
            &["sparks".into()],
            false,
            false,
            10,
            None,
            false,
            10,
            "claude",
            "abort3b-sparks",
        )
        .unwrap()
        .expect("bare sparks waiter must re-parse under restored legacy config and grant cleanly");
        let locks = grant.granted_locks.clone();
        release_ticket(&mut c, grant.ticket_seq).unwrap();
        locks
    });
    thread::sleep(Duration::from_millis(350));
    std::fs::write(&tmp_cfg, LEGACY_CLUSTER_TOML).unwrap();
    std::fs::rename(&tmp_cfg, repo.join("peerswarm.toml")).unwrap();
    let sparks_locks = t_sparks.join().expect("sparks thread panicked");
    assert_eq!(sparks_locks, vec!["sparks".to_string()]);
    assert!(
        started2.elapsed() < Duration::from_secs(5),
        "bare sparks waiter must recover promptly after config revert"
    );
}

#[test]
fn swarm1326_counted_predecessor_respects_surplus_and_drain() {
    let (_tmp, ws, _conn) = setup_ws(POOL_CLUSTER_TOML, true);
    let (pid, ticks) = current_pid_and_ticks();
    let now = 1_800_000_000.0;
    let held = [make_pool_ticket(
        1, &["gpu0"], "held", pid, ticks, Some(100), Some(now + 100.0), None, None,
    )];
    let mut allocs = HashMap::new();
    insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
    let mut queued = [
        make_pool_ticket(2, &["gpu0", "sparks:4"], "queued", pid, ticks, Some(15), None, None, None),
        make_pool_ticket(3, &["sparks:2", "gpu1"], "queued", pid, ticks, None, None, None, None),
    ];
    let mut drains = BTreeMap::new();
    let shadow = |queue: &[ResourceTicket], drains: &BTreeMap<String, ResourceDrain>| {
        compute_blocking_deadlines_with_drains(&ws, &held, queue, &allocs, drains, 4, now)[&3]
    };
    assert_eq!(shadow(&queued, &drains), None);
    for name in ["rhea", "kiwi", "emu"] {
        drains.insert(name.into(), ResourceDrain {
            resource: name.into(),
            reason: "test".into(),
            drained_by: "agy".into(),
            drained_at: now_iso(),
        });
        if name == "rhea" {
            assert_eq!(shadow(&queued, &drains), Some(now + 200.0));
            queued[0].no_backfill = true;
            assert_eq!(shadow(&queued, &drains), Some(now + 100.0));
            queued[0].no_backfill = false;
        }
    }
    // The four-member predecessor is now infeasible and reserves nothing.
    assert_eq!(shadow(&queued, &drains), None);
}

// Replays and randomized workloads adapted from review #4799.
mod swarm1326 {
    use super::*;
    const T0: f64 = 1_800_000_000.0;
    struct Rng(u64);
    impl Rng {
        fn n(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn r(&mut self, n: usize) -> usize {
            (self.n() % n as u64) as usize
        }
    }
    type Allocs = HashMap<i64, HashMap<String, Vec<i64>>>;
    fn iso(t: f64) -> String {
        chrono::DateTime::from_timestamp(t as i64, 0).unwrap().to_rfc3339()
    }
    fn tk(seq: i64, res: &[&str], max: Option<i64>, created: f64) -> ResourceTicket {
        let mut t = make_pool_ticket(seq, res, "queued", 1, 1, max, None, None, None);
        t.created_at = iso(created);
        t
    }
    fn grant(
        ws: &Workspace,
        t: &ResourceTicket,
        held: &[ResourceTicket],
        q: &[ResourceTicket],
        a: &Allocs,
        drains: &BTreeMap<String, ResourceDrain>,
        now: f64,
    ) -> Option<(BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>)> {
        evaluate_grant_eligibility_with_drains_at(
            ws,
            t.seq,
            &t.resources,
            t.exclusive,
            t.is_gate,
            t.max_run_secs.and_then(|m| u64::try_from(m).ok()),
            t.no_backfill,
            t.stop_grace_secs.max(0) as u64,
            false,
            &HashSet::new(),
            held,
            q,
            a,
            drains,
            now,
        )
    }
    fn do_grant(
        t: &ResourceTicket,
        g: (BTreeMap<String, Vec<i64>>, Option<i64>, Option<f64>),
        held: &mut Vec<ResourceTicket>,
        q: &mut Vec<ResourceTicket>,
        a: &mut Allocs,
    ) {
        for (r, s) in &g.0 {
            for o in a.values() {
                if let Some(os) = o.get(r) {
                    assert!(os.iter().all(|x| !s.contains(x)), "DOUBLE GRANT {r}");
                }
            }
        }
        q.retain(|x| x.seq != t.seq);
        let mut h = t.clone();
        h.state = "held".into();
        h.release_by_epoch = g.2;
        h.granted_resources = Some(g.0.keys().cloned().collect());
        held.push(h);
        a.insert(t.seq, g.0.into_iter().collect());
    }

    fn incident_queue() -> (Vec<ResourceTicket>, Allocs, Vec<ResourceTicket>) {
        let mut h1 = tk(1, &["gpu0", "gpu1"], Some(815), T0 - 60.0);
        h1.state = "held".into();
        h1.release_by_epoch = Some(T0 + 900.0);
        let mut h2 = tk(2, &["moa"], Some(1205), T0 - 60.0);
        h2.state = "held".into();
        h2.release_by_epoch = Some(T0 + 1290.0);
        let mut a = Allocs::new();
        insert_alloc(&mut a, 1, "gpu0", vec![0]);
        insert_alloc(&mut a, 1, "gpu1", vec![0]);
        insert_alloc(&mut a, 2, "moa", vec![0]);
        let mut q = vec![];
        for (i, m) in [660, 780, 900, 1020, 1140].into_iter().enumerate() {
            q.push(tk(10 + i as i64, &["gpu0", "gpu1"], Some(m), T0 - 50.0));
        }
        for i in 0..3 {
            q.push(tk(20 + i, &["moa"], Some(1500), T0 - 40.0));
        }
        q.push(tk(30, &["gpu0", "gpu1", "moa", "ostrich", "emu", "kiwi"], Some(3600), T0 - 30.0));
        for (i, r) in ["ostrich", "emu", "kiwi"].into_iter().enumerate() {
            q.push(tk(40 + i as i64, &[r], Some(2700), T0 - 20.0));
        }
        (vec![h1, h2], a, q)
    }

    #[test]
    fn incident_queue_under_early_release() {
        let (_t, ws, _c) = setup_ws(POOL_CLUSTER_TOML, true);
        let d = BTreeMap::new();
        let (held, a, q) = incident_queue();
        let w = compute_blocking_deadlines_with_drains(&ws, &held, &q, &a, &d, 1000, T0);
        assert_eq!(w[&30], Some(T0 + 3090.0));
        let hol = compute_hol_blockers_with_drains(&ws, &held, &q[..9], &a, &d, T0);
        for r in ["ostrich", "emu", "kiwi"] {
            assert_eq!(hol[r].earliest_start_epoch, Some(T0 as i64 + 3090));
        }
        // Timeline. frac = share of its budget each older job really uses.
        for (frac, expected) in [(1.0f64, 5790.0), (0.5, 2895.0), (0.2, 2700.0)] {
            let (mut held, mut a, mut q) = incident_queue();
            let mut end: HashMap<i64, f64> = [(1, T0 + 900.0 * frac), (2, T0 + 1290.0 * frac)].into();
            let (mut now, mut log) = (T0, vec![]);
            loop {
                loop {
                    let mut any = false;
                    for t in q.clone() {
                        if let Some(g) = grant(&ws, &t, &held, &q, &a, &d, now) {
                            do_grant(&t, g, &mut held, &mut q, &mut a);
                            let dur = t.max_run_secs.unwrap() as f64;
                            // tickets 40.. are given their whole budget: worst case for #30
                            end.insert(t.seq, now + if t.seq >= 40 { dur } else { dur * frac });
                            if t.seq >= 30 {
                                log.push((t.seq, now - T0));
                            }
                            any = true;
                            break;
                        }
                    }
                    if !any {
                        break;
                    }
                }
                if q.is_empty() {
                    break;
                }
                assert!(!end.is_empty(), "queue stalled");
                now = end.values().copied().fold(f64::INFINITY, f64::min);
                let done: Vec<i64> = end.iter().filter(|x| *x.1 <= now).map(|x| *x.0).collect();
                for s in done {
                    end.remove(&s);
                    a.remove(&s);
                    held.retain(|h| h.seq != s);
                }
            }
            assert_eq!(log, [(40, 0.0), (41, 0.0), (42, 0.0), (30, expected)]);
        }
    }

    #[test]
    fn randomized_status_grant_parity() {
        let (_t, ws, _c) = setup_ws(POOL_CLUSTER_TOML, true);
        let all: &[&[&str]] = &[
            &["gpu0"],
            &["gpu1"],
            &["gpu0", "gpu1"],
            &["gpu:1"],
            &["moa"],
            &["ostrich"],
            &["gpu0", "moa"],
            &["gpu1", "ostrich"],
            &["sparks:2", "gpu1"],
            &["gpu0", "sparks:4"],
            &["sparks:6"],
            &["moa", "gpu:1"],
            &["ostrich", "emu"],
            &["sparks:1"],
        ];
        for concrete in [true, false] {
            let combos: Vec<&[&str]> =
                all.iter().copied().filter(|c| !concrete || c.iter().all(|r| !r.contains(':'))).collect();
            let mut probes = 0;
            for trial in 0..6000u64 {
                let mut g = Rng(0x5000 + trial);
                let now = T0;
                let (mut held, mut a, mut q): (Vec<ResourceTicket>, Allocs, Vec<ResourceTicket>) =
                    (vec![], Allocs::new(), vec![]);
                let d = BTreeMap::new();
                for s in 1..=(1 + g.r(3)) as i64 {
                    let t = tk(
                        s,
                        combos[g.r(combos.len())],
                        [None, Some(100), Some(600), Some(1800)][g.r(4)],
                        now,
                    );
                    if let Some(x) = grant(&ws, &t, &held, &[], &a, &d, now) {
                        do_grant(&t, x, &mut held, &mut q, &mut a);
                    }
                }
                for i in 0..(2 + g.r(4)) as i64 {
                    q.push(tk(
                        10 + i,
                        combos[g.r(combos.len())],
                        [None, Some(60), Some(500), Some(2400)][g.r(4)],
                        now - [0.0, 5000.0][g.r(2)],
                    ));
                }
                for (r, info) in compute_hol_blockers_with_drains(&ws, &held, &q, &a, &d, now) {
                    if info.bypass_free_slots > 0 {
                        continue;
                    }
                    let rem = info.earliest_start_epoch.map_or(0, |ep| ep - now as i64);
                    let mut p = tk(900_000, &[r.as_str()], Some((rem - 5).max(1)), now);
                    p.stop_grace_secs = 0;
                    if rem >= 6 {
                        probes += 1;
                        assert!(
                            grant(&ws, &p, &held, &q, &a, &d, now).is_some(),
                            "{trial} {concrete} {r} {rem}"
                        );
                    }
                    p.max_run_secs = Some((rem - 4).max(1));
                    assert!(grant(&ws, &p, &held, &q, &a, &d, now).is_none(), "{trial} {concrete} {r} {rem}");
                }
            }
            println!("concrete={concrete}: {probes} probes");
            assert!(probes > 100);
        }
    }
    #[test]
    fn pool_shortcut_respects_start_and_gate() {
        let (_t, ws, _c) = setup_ws(POOL_CLUSTER_TOML, true);
        let mut h = tk(1, &["gpu0"], Some(15), T0);
        h.state = "held".into();
        h.release_by_epoch = Some(T0 + 100.0);
        let mut a = Allocs::new();
        insert_alloc(&mut a, 1, "gpu0", vec![0]);
        let d = BTreeMap::new();
        // #3 would run 105 s; #2 needs all Sparks at +100. The shortcut must be refused.
        let q = vec![tk(2, &["gpu0", "sparks:6"], Some(60), T0), tk(3, &["sparks:1", "gpu1"], Some(20), T0)];
        let w = compute_blocking_deadlines_with_drains(&ws, &[h.clone()], &q, &a, &d, 9, T0);
        assert_eq!(w[&2], Some(T0 + 100.0));
        assert_eq!(w[&3], Some(T0 + 245.0));
        let mut g = tk(2, &["gpu0", "moa"], Some(60), T0);
        g.is_gate = true;
        let w = compute_blocking_deadlines_with_drains(
            &ws,
            &[h.clone()],
            &[g, tk(3, &["moa"], None, T0)],
            &a,
            &d,
            9,
            T0,
        );
        assert_eq!(w[&3], Some(T0 + 100.0));
    }

    #[test]
    fn unbounded_holder_prevents_projected_finish_from_creating_a_shortcut() {
        // #1123 with a fresh enqueue timestamp, both concrete and counted.
        let (_t, ws, _c) = setup_ws(POOL_CLUSTER_TOML, true);
        let d = BTreeMap::new();
        let mut held = vec![];
        let mut a = Allocs::new();
        for h in [tk(1, &["moa"], None, T0), tk(2, &["gpu1"], Some(525), T0)] {
            let g = grant(&ws, &h, &held, &[], &a, &d, T0).unwrap();
            do_grant(&h, g, &mut held, &mut vec![], &mut a);
        }
        for (head, lock) in [("moa", "moa"), ("sparks:6", "sparks:1")] {
            let mut q = [
                tk(3, &[head], Some(10), T0),
                tk(4, &["gpu0", "gpu1"], Some(300), T0),
                tk(5, &["gpu0", lock], Some(120), T0),
            ];
            q[0].stop_grace_secs = 2;
            let w = compute_blocking_deadlines(&ws, &held, &q, &a, 6, T0);
            assert_eq!(w[&3], None);
            assert_eq!(w[&4], Some(T0 + 610.0));
            assert_eq!(w[&5], Some(T0 + 995.0), "no shortcut at +17s on {lock}");
            let hol = compute_hol_blockers(&ws, &held, &q, &a, T0);
            assert_eq!(hol["gpu0"].earliest_start_epoch, Some(T0 as i64 + 610));
            let mut probe = tk(6, &["gpu0"], Some(20), T0);
            probe.stop_grace_secs = 2;
            assert!(grant(&ws, &probe, &held, &q, &a, &d, T0).is_some());
        }
    }

    #[test]
    fn tied_finishes_keep_the_earlier_absolute_cap() {
        let (_t, ws, _c) = setup_ws(POOL_CLUSTER_TOML, true);
        let d = BTreeMap::new();
        let mut held = vec![];
        let mut a = Allocs::new();
        for (seq, resource, budget) in [(1, "gpu0", 15), (2, "gpu1", 115)] {
            let h = tk(seq, &[resource], Some(budget), T0);
            let granted = grant(&ws, &h, &held, &[], &a, &d, T0).unwrap();
            do_grant(&h, granted, &mut held, &mut vec![], &mut a);
        }
        // Both finish at +300. Carry the earlier +1900 cap rather than +2000.
        let q = [
            tk(3, &["gpu0"], Some(115), T0),
            tk(4, &["gpu1"], Some(15), T0),
            tk(5, &["gpu0", "gpu1"], Some(5000), T0),
            tk(6, &["gpu1"], None, T0),
        ];
        let w = compute_blocking_deadlines(&ws, &held, &q, &a, 7, T0);
        assert_eq!(w[&5], Some(T0 + 300.0));
        assert_eq!(w[&6], Some(T0 + 1900.0));
    }

    #[test]
    fn soft_pin_surplus_is_protected_in_status() {
        // Mixed trial 3840: a moa probe would steal surplus from grantable #11.
        let (_t, ws, _c) = setup_ws(POOL_CLUSTER_TOML, true);
        let d = BTreeMap::new();
        let mut held = vec![];
        let mut a = Allocs::new();
        let h = tk(1, &["gpu0", "gpu1"], Some(100), T0);
        let granted = grant(&ws, &h, &held, &[], &a, &d, T0).unwrap();
        do_grant(&h, granted, &mut held, &mut vec![], &mut a);
        let q = [
            tk(10, &["gpu0", "sparks:4"], Some(2400), T0),
            tk(11, &["ostrich", "emu"], Some(500), T0 - 5000.0),
            tk(12, &["sparks:6"], Some(2400), T0 - 5000.0),
            tk(13, &["moa", "gpu:1"], None, T0 - 5000.0),
        ];
        assert!(grant(&ws, &q[1], &held, &q, &a, &d, T0).is_some());
        let probe = tk(14, &["moa"], Some(1), T0);
        assert!(grant(&ws, &probe, &held, &q, &a, &d, T0).is_none());
        assert_eq!(compute_hol_blockers(&ws, &held, &q, &a, T0)["moa"].earliest_start_epoch, None);
    }
}

// =========================================================================
// #1719 PR 1a Part 1: `peerswarm resource drop`, guarded dropping transition,
// hardened `check_nesting_in_tx`, concrete-host `--exclusive` companion &
// full-slot locks, and `gpu:1+sparks:4` non-HOL-blocking acceptance tests.
// =========================================================================
mod resource_drop_1719 {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;

    const ROCE_8SPARK_RELEASE_BUILD_TOML: &str = r#"
[project]
name = "drop1719-roce8"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu0", "gpu1", "ostrich", "dodo", "emu", "kiwi", "rhea", "moa", "cassowary", "kakapo", "cassowary-gpu", "kakapo-gpu", "release-build", "build", "export-mem"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.gpu0]
capacity = 1
device_id = "0"
fail_closed_teardown = true

[resources.definitions.gpu1]
capacity = 1
device_id = "1"
fail_closed_teardown = true

[resources.definitions.ostrich]
capacity = 1
ssh_host = "ostrich"
fail_closed_teardown = true

[resources.definitions.dodo]
capacity = 1
ssh_host = "dodo"
fail_closed_teardown = true

[resources.definitions.emu]
capacity = 1
ssh_host = "emu"
fail_closed_teardown = true

[resources.definitions.kiwi]
capacity = 1
ssh_host = "kiwi"
fail_closed_teardown = true

[resources.definitions.rhea]
capacity = 1
ssh_host = "rhea"
fail_closed_teardown = true

[resources.definitions.moa]
capacity = 1
ssh_host = "moa"
fail_closed_teardown = true

[resources.definitions.cassowary]
capacity = 3
ssh_host = "cassowary"
fail_closed_teardown = false

[resources.definitions.kakapo]
capacity = 3
ssh_host = "kakapo"
fail_closed_teardown = false

[resources.definitions.cassowary-gpu]
capacity = 1
ssh_host = "cassowary"
fail_closed_teardown = true

[resources.definitions.kakapo-gpu]
capacity = 1
ssh_host = "kakapo"
fail_closed_teardown = true

[resources.definitions.release-build]
capacity = 1

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1

[resources.pools.gpu]
allocatable = true
members = ["gpu0", "gpu1"]
export_env = "PEERSWARM_GPU_DEVICES"
export_locks_env = "PEERSWARM_GPU_LOCKS"

[resources.pools.sparks]
allocatable = true
members = ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich", "cassowary", "kakapo"]
export_env = "PEERSWARM_SPARK_HOSTS"
exclusive_members = true
member_companions = { kakapo = ["kakapo-gpu"], cassowary = ["cassowary-gpu"] }
legacy_bare_members = ["ostrich", "dodo", "emu", "kiwi"]
"#;

    fn lock_vec(locks: &[&str]) -> Vec<String> {
        locks.iter().map(|s| (*s).to_string()).collect()
    }

    fn acquire_now(
        ws: &Workspace,
        conn: &mut Connection,
        locks: &[&str],
        exclusive: bool,
        owner: &str,
        label: &str,
    ) -> GrantInfo {
        acquire_ticket_with_options_deadline(
            ws,
            conn,
            &lock_vec(locks),
            exclusive,
            false,
            0,
            Instant::now() + Duration::from_secs(5),
            None,
            true,
            10,
            owner,
            label,
            &TicketMeta::default(),
            false,
            false,
        )
        .unwrap()
        .expect("expected immediate grant")
    }

    fn try_acquire_now(
        ws: &Workspace,
        conn: &mut Connection,
        locks: &[&str],
        exclusive: bool,
        owner: &str,
        label: &str,
    ) -> Result<std::result::Result<GrantInfo, i32>> {
        acquire_ticket_with_options_deadline(
            ws,
            conn,
            &lock_vec(locks),
            exclusive,
            false,
            0,
            Instant::now() + Duration::from_secs(5),
            None,
            true,
            10,
            owner,
            label,
            &TicketMeta::default(),
            false,
            false,
        )
    }

    fn insert_held_ticket(
        conn: &Connection,
        seq: i64,
        pid: i64,
        ticks: i64,
        resources: &[&str],
        granted: Option<&[&str]>,
        exclusive: bool,
        allocs: &[(&str, &[i64])],
    ) {
        let res_json = serde_json::to_string(resources).unwrap();
        let granted_json = granted.map(|g| serde_json::to_string(g).unwrap());
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
             VALUES (?1, ?2, ?3, ?4, 0, 'held', ?5, ?6, 'agy', 'test-cmd', '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
            params![seq, res_json, granted_json, exclusive as i64, pid, ticks],
        )
        .unwrap();
        for (res, slots) in allocs {
            for &slot in *slots {
                conn.execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, ?3)",
                    params![seq, res, slot],
                )
                .unwrap();
            }
        }
    }

    fn allocs_map(conn: &Connection, seq: i64) -> BTreeMap<String, Vec<i64>> {
        let mut stmt = conn
            .prepare(
                "SELECT resource, slot_index FROM resource_allocations
                  WHERE ticket_seq = ?1 ORDER BY resource, slot_index",
            )
            .unwrap();
        let mut out: BTreeMap<String, Vec<i64>> = BTreeMap::new();
        for row in stmt
            .query_map(params![seq], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })
            .unwrap()
        {
            let (r, s) = row.unwrap();
            out.entry(r).or_default().push(s);
        }
        out
    }

    fn granted_vec(conn: &Connection, seq: i64) -> Vec<String> {
        let raw: String = conn
            .query_row(
                "SELECT granted_resources_json FROM resource_tickets WHERE seq = ?1",
                params![seq],
                |r| r.get(0),
            )
            .unwrap();
        serde_json::from_str(&raw).unwrap()
    }

    fn ticket_state(conn: &Connection, seq: i64) -> (String, Option<i64>, Option<String>) {
        conn.query_row(
            "SELECT state, fenced_job_id, fence_reason FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
    }

    fn partial_release_token(conn: &Connection, seq: i64) -> Option<String> {
        conn.query_row(
            "SELECT token FROM resource_partial_releases WHERE ticket_seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .optional()
        .unwrap()
    }

    fn make_mock_exec(dir: &Path, name: &str, body: &str) -> PathBuf {
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        let mut perms = std::fs::metadata(&p).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&p, perms).unwrap();
        p
    }

    #[test]
    fn drop_partial_release_unblocks_waiters_validates_inputs_and_enforces_auth() {
        let (tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let sib = LiveSibling::spawn();

        let grant = acquire_now(
            &ws,
            &mut conn,
            &["release-build", "export-mem", "build", "ostrich"],
            false,
            "agy",
            "release-build-main",
        );
        let seq = grant.ticket_seq;
        assert_eq!(
            grant.granted_locks,
            vec!["ostrich", "release-build", "build", "export-mem"]
        );

        // Before dropping export-mem or ostrich, queued sibling contenders cannot acquire.
        let tx_before = conn.unchecked_transaction().unwrap();
        let held_before = load_tickets_by_state_in_tx(&tx_before, "held").unwrap();
        let allocs_before = load_allocations_in_tx(&tx_before).unwrap();
        drop(tx_before);
        let empty_drains = BTreeMap::new();
        let q_be = make_pool_ticket(900, &["build", "export-mem"], "queued", sib.pid, sib.ticks, None, None, None, None);
        let q_sp = make_pool_ticket(901, &["sparks:1"], "queued", sib.pid, sib.ticks, None, None, None, None);
        assert!(
            evaluate_grant_eligibility(
                &ws, 900, &q_be.resources, false, false, None, true, 10, false,
                &HashSet::new(), &held_before, &[], &allocs_before, &empty_drains,
            )
            .is_none(),
            "build,export-mem must wait while export-mem is held"
        );
        // sparks:1 CAN take another Spark right now (moa), while ostrich itself is blocked.
        let q_ost = make_pool_ticket(902, &["ostrich"], "queued", sib.pid, sib.ticks, None, None, None, None);
        assert!(
            evaluate_grant_eligibility(
                &ws, 902, &q_ost.resources, false, false, None, true, 10, false,
                &HashSet::new(), &held_before, &[], &allocs_before, &empty_drains,
            )
            .is_none(),
            "ostrich must wait while ostrich is held"
        );
        assert!(
            evaluate_grant_eligibility(
                &ws, 901, &q_sp.resources, false, false, None, true, 10, false,
                &HashSet::new(), &held_before, &[], &allocs_before, &empty_drains,
            )
            .is_some(),
            "sparks:1 must remain grantable on free Sparks"
        );

        // Input validation refusals.
        for (label, locks) in [
            ("empty list", vec![]),
            ("empty token", vec!["".to_string()]),
            ("counted pool token", vec!["sparks:1".to_string()]),
            ("duplicate token", vec!["build".to_string(), "build".to_string()]),
            ("unknown resource", vec!["bogus".to_string()]),
            ("unheld resource", vec!["dodo".to_string()]),
            ("all remaining locks", vec!["release-build".to_string(), "export-mem".to_string(), "build".to_string(), "ostrich".to_string()]),
        ] {
            let err = drop_ticket_locks_with_teardown(
                &ws,
                &mut conn,
                DropOptions {
                    seq,
                    locks,
                    ready_file: None,
                    container: None,
                    surrender: false,
                    force: false,
                    verify_budget: Duration::from_secs(5),
                },
                |_, _, _| Ok(()),
            )
            .expect_err(label);
            assert!(!err.to_string().is_empty(), "{label}");
        }
        assert!(drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: 99999,
            locks: lock_vec(&["build"]),
            ready_file: None,
            container: None,
            surrender: false,
            force: false,
            verify_budget: Duration::from_secs(5),
        }).is_err());

        // Drop export-mem (classified fail_closed_teardown in peerswarm -> runs teardown hook).
        let mut export_mem_hook = false;
        let res1 = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq,
                locks: lock_vec(&["export-mem.lock"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(5),
            },
            |_, _, ctx| {
                export_mem_hook = true;
                assert!(ctx.local_fail_closed);
                Ok(())
            },
        )
        .unwrap();
        assert!(export_mem_hook, "fail-closed export-mem drop must invoke teardown hook");
        assert!(res1.teardown_checked);
        assert_eq!(res1.authorized_by, "holder_pid");
        assert_eq!(res1.dropped_locks, vec!["export-mem"]);
        assert_eq!(res1.remaining_locks, vec!["ostrich", "release-build", "build"]);
        assert_eq!(granted_vec(&conn, seq), vec!["ostrich", "release-build", "build"]);
        assert!(!allocs_map(&conn, seq).contains_key("export-mem"));
        assert!(partial_release_token(&conn, seq).is_none());

        // Already-freed export-mem is rejected cleanly.
        let err_dup = drop_ticket_locks(
            &ws,
            &mut conn,
            DropOptions {
                seq,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(5),
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err_dup.contains("already freed"), "got: {err_dup}");

        // build,export-mem is immediately grantable after dropping export-mem!
        let tx = conn.unchecked_transaction().unwrap();
        let held_after_em = load_tickets_by_state_in_tx(&tx, "held").unwrap();
        let allocs_after_em = load_allocations_in_tx(&tx).unwrap();
        drop(tx);
        assert!(
            evaluate_grant_eligibility(
                &ws, 900, &q_be.resources, false, false, None, true, 10, false,
                &HashSet::new(), &held_after_em, &[], &allocs_after_em, &empty_drains,
            )
            .is_some(),
            "build,export-mem must be immediately grantable after export-mem drop"
        );

        // Audit event `resource.partial_release` emitted.
        let (kind, details_raw): (String, String) = conn
            .query_row(
                "SELECT kind, details_json FROM events WHERE kind = 'resource.partial_release' ORDER BY id DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(kind, "resource.partial_release");
        let details: serde_json::Value = serde_json::from_str(&details_raw).unwrap();
        assert_eq!(details["ticket_seq"], seq);
        assert_eq!(details["dropped_resources"], serde_json::json!(["export-mem"]));
        assert_eq!(
            details["remaining_resources"],
            serde_json::json!(["ostrich", "release-build", "build"])
        );
        assert_eq!(details["authorized_by"], "holder_pid");

        // Drop ostrich (fail-closed -> runs teardown hook).
        let mut ostrich_hook = false;
        let res2 = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(5),
            },
            |_, _, ctx| {
                ostrich_hook = true;
                assert_eq!(ctx.dropped_resources, &["ostrich".to_string()]);
                assert_eq!(ctx.remote_fail_closed_hosts, &["ostrich".to_string()]);
                Ok(())
            },
        )
        .unwrap();
        assert!(ostrich_hook);
        assert!(res2.teardown_checked);
        assert_eq!(res2.dropped_locks, vec!["ostrich"]);
        assert_eq!(res2.remaining_locks, vec!["release-build", "build"]);

        // `resource_status` and `exclusive_hosts` agree that ostrich is free while build/release-build remain held.
        let status = resource_status(&ws, &mut conn).unwrap();
        let ost_entry = status.resources.iter().find(|r| r.name == "ostrich").unwrap();
        assert_eq!(ost_entry.held_slots, 0);
        let rb_entry = status.resources.iter().find(|r| r.name == "release-build").unwrap();
        assert_eq!(rb_entry.held_slots, 1);
        let excl = exclusive_hosts(&ws, &mut conn, &ExclusiveHostsOptions::default()).unwrap();
        assert!(!excl.hosts["ostrich"].in_use, "dropped ostrich must be free in exclusive_hosts");

        // Authorization checks using sibling-owned ticket.
        reassign_ticket_to_sibling(&conn, seq, &sib);
        let unauth_err = drop_ticket_locks(
            &ws,
            &mut conn,
            DropOptions {
                seq,
                locks: lock_vec(&["build"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(5),
            },
        )
        .unwrap_err()
        .to_string();
        assert!(unauth_err.contains("unauthorized"), "got: {unauth_err}");

        // Bad ready-files (missing, wrong seq, wrong pid) fail closed without --force.
        let missing_rf = tmp.path().join("missing.json");
        assert!(drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq, locks: lock_vec(&["build"]), ready_file: Some(&missing_rf),
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).is_err());

        let wrong_seq_rf = tmp.path().join("wrong_seq.json");
        std::fs::write(&wrong_seq_rf, serde_json::json!({"ticket_seq": seq + 1, "pid": sib.pid}).to_string()).unwrap();
        assert!(drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq, locks: lock_vec(&["build"]), ready_file: Some(&wrong_seq_rf),
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).is_err());

        let wrong_pid_rf = tmp.path().join("wrong_pid.json");
        std::fs::write(&wrong_pid_rf, serde_json::json!({"ticket_seq": seq, "pid": my_pid}).to_string()).unwrap();
        assert!(drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq, locks: lock_vec(&["build"]), ready_file: Some(&wrong_pid_rf),
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).is_err());

        // Matching --ready-file authorizes dropping pure CPU-only `build` without teardown hook.
        let good_rf = tmp.path().join("good.json");
        std::fs::write(&good_rf, serde_json::json!({"ticket_seq": seq, "pid": sib.pid}).to_string()).unwrap();
        let mut cpu_hook_called = false;
        let res3 = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq,
                locks: lock_vec(&["build"]),
                ready_file: Some(&good_rf),
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(5),
            },
            |_, _, _| {
                cpu_hook_called = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(!cpu_hook_called, "pure CPU-only build drop must not invoke teardown hook");
        assert!(!res3.teardown_checked);
        assert_eq!(res3.authorized_by, "ready_file");
        assert_eq!(res3.remaining_locks, vec!["release-build"]);

        // Dropping the last remaining lock is refused.
        let last_err = drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq, locks: lock_vec(&["release-build"]), ready_file: Some(&good_rf),
            container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
        }).unwrap_err().to_string();
        assert!(last_err.contains("cannot drop all remaining locks"), "got: {last_err}");

        // --force authorizes recovery on sibling-owned ticket; ancestor_pid authorizes descendant.
        manual_release(&mut conn, seq, true).unwrap();
        let force_seq = 500;
        insert_held_ticket(
            &conn, force_seq, sib.pid, sib.ticks,
            &["release-build", "build"], Some(&["release-build", "build"]), false,
            &[("release-build", &[0]), ("build", &[1])],
        );
        let res_force = drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: force_seq, locks: lock_vec(&["build"]), ready_file: None,
            container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
        }).unwrap();
        assert_eq!(res_force.authorized_by, "force");
        manual_release(&mut conn, force_seq, true).unwrap();

        let anc = ancestor_pids(my_pid);
        if let Some(&(parent_pid, parent_ticks)) = anc.iter().find(|&&(p, _)| p != my_pid) {
            let anc_seq = 501;
            insert_held_ticket(
                &conn, anc_seq, parent_pid, parent_ticks,
                &["release-build", "build"], Some(&["release-build", "build"]), false,
                &[("release-build", &[0]), ("build", &[2])],
            );
            let res_anc = drop_ticket_locks(&ws, &mut conn, DropOptions {
                seq: anc_seq, locks: lock_vec(&["build"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            }).unwrap();
            assert_eq!(res_anc.authorized_by, "ancestor_pid");
            manual_release(&mut conn, anc_seq, true).unwrap();
        }

        // Nested pass-through ticket (empty own allocs, enclosing_gate_seq set) cannot drop.
        let pass_seq = 502;
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
             VALUES (?1, '[\"release-build\",\"build\"]', '[\"release-build\",\"build\"]', 0, 0, 'held', ?2, ?3, 'agy', 'nested', ?4, '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
            params![pass_seq, my_pid, my_ticks, seq],
        ).unwrap();
        let pass_err = drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: pass_seq, locks: lock_vec(&["build"]), ready_file: None,
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).unwrap_err().to_string();
        assert!(pass_err.contains("pass-through"), "got: {pass_err}");

        // Queued / released ticket cannot drop.
        let q_seq = 503;
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, state, pid, pid_start_ticks, owner, command, created_at)
             VALUES (?1, '[\"release-build\",\"build\"]', 'queued', ?2, ?3, 'agy', 'q', '2026-12-31T00:00:00Z')",
            params![q_seq, my_pid, my_ticks],
        ).unwrap();
        assert!(drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: q_seq, locks: lock_vec(&["build"]), ready_file: None,
            container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
        }).is_err());

        assert!(drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq, locks: lock_vec(&["release-build"]), ready_file: None,
            container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
        }).is_err());
    }

    #[test]
    fn drop_member_and_companion_atomically_and_exclusive_concrete_host_compat() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let sib1 = LiveSibling::spawn();
        let sib2 = LiveSibling::spawn();

        // 1. Standalone non-exclusive kakapo still grants 1/3 build slot without kakapo-gpu,
        //    and light GPU run kakapo,kakapo-gpu fits beside another 1/3 build slot.
        insert_held_ticket(
            &conn, 10, sib1.pid, sib1.ticks,
            &["kakapo"], Some(&["kakapo"]), false, &[("kakapo", &[0])],
        );
        let light_gpu = acquire_now(
            &ws, &mut conn, &["kakapo", "kakapo-gpu"], false, "agy", "light-gpu-oracle",
        );
        assert_eq!(light_gpu.slots["kakapo"].len(), 1);
        assert_eq!(light_gpu.slots["kakapo-gpu"], vec![0]);
        reassign_ticket_to_sibling(&conn, light_gpu.ticket_seq, &sib2);

        // kakapo --exclusive cannot grant while 1/3 kakapo or kakapo-gpu is held.
        let excl_blocked = try_acquire_now(&ws, &mut conn, &["kakapo"], true, "agy", "dist-excl").unwrap();
        assert_eq!(excl_blocked.err(), Some(EXIT_WAIT_TIMEOUT));
        manual_release(&mut conn, light_gpu.ticket_seq, true).unwrap();
        let excl_blocked2 = try_acquire_now(&ws, &mut conn, &["kakapo"], true, "agy", "dist-excl").unwrap();
        assert_eq!(excl_blocked2.err(), Some(EXIT_WAIT_TIMEOUT));
        manual_release(&mut conn, 10, true).unwrap();

        // Older queued kakapo --exclusive reserves companion kakapo-gpu against younger kakapo-gpu.
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
             VALUES (20, '[\"kakapo\"]', 1, 0, 'queued', ?1, ?2, 'agy', 'older-excl', '2026-12-31T00:00:00Z')",
            params![sib1.pid, sib1.ticks],
        ).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let queued = load_tickets_by_state_in_tx(&tx, "queued").unwrap();
        let held_empty = load_tickets_by_state_in_tx(&tx, "held").unwrap();
        let allocs_empty = load_allocations_in_tx(&tx).unwrap();
        drop(tx);
        assert!(
            evaluate_grant_eligibility(
                &ws, 21, &lock_vec(&["kakapo-gpu"]), false, false, None, true, 10, false,
                &HashSet::new(), &held_empty, &queued, &allocs_empty, &BTreeMap::new(),
            )
            .is_none(),
            "younger kakapo-gpu must not jump ahead of older queued kakapo --exclusive"
        );
        conn.execute("DELETE FROM resource_tickets WHERE seq = 20", []).unwrap();

        // Drained/dead-fenced companion blocks kakapo --exclusive.
        let mut drains = BTreeMap::new();
        drains.insert(
            "kakapo-gpu".to_string(),
            ResourceDrain {
                resource: "kakapo-gpu".to_string(),
                reason: "maint".to_string(),
                drained_by: "test".to_string(),
                drained_at: "2026-12-31T00:00:00Z".to_string(),
            },
        );
        assert!(check_ticket_feasibility(
            &ws, &lock_vec(&["kakapo"]), true, false, &drains, &HashMap::new(), &BTreeMap::new()
        ).is_err());
        let mut dead = HashMap::new();
        dead.insert("kakapo-gpu".to_string(), 1usize);
        assert!(check_ticket_feasibility(
            &ws, &lock_vec(&["kakapo"]), true, false, &BTreeMap::new(), &dead, &BTreeMap::new()
        ).is_err());
        // Non-exclusive 1/3 kakapo build slot is unaffected by drained kakapo-gpu.
        assert!(check_ticket_feasibility(
            &ws, &lock_vec(&["kakapo"]), false, false, &drains, &HashMap::new(), &BTreeMap::new()
        ).is_ok());

        // 2. Exclusive concrete kakapo acquires all 3 slots + kakapo-gpu atomically.
        let k_excl = acquire_now(&ws, &mut conn, &["release-build", "kakapo"], true, "agy", "k-excl");
        let k_seq = k_excl.ticket_seq;
        assert_eq!(k_excl.slots["kakapo"], vec![0, 1, 2]);
        assert_eq!(k_excl.slots["kakapo-gpu"], vec![0]);

        // Companion-only drop refused fail-closed while kakapo stays held.
        let comp_err = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: k_seq, locks: lock_vec(&["kakapo-gpu"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap_err().to_string();
        assert!(comp_err.contains("companion-only"), "got: {comp_err}");

        // Atomic drop of kakapo drops all 3 slots + kakapo-gpu (and checks fail-closed teardown because kakapo-gpu is fail-closed).
        let mut saw_comp_in_ctx = false;
        let res = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: k_seq, locks: lock_vec(&["kakapo"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, ctx| {
                assert_eq!(ctx.dropped_resources, &["kakapo", "kakapo-gpu"]);
                assert_eq!(ctx.dropped_slots["kakapo"], vec![0, 1, 2]);
                assert_eq!(ctx.dropped_slots["kakapo-gpu"], vec![0]);
                assert_eq!(ctx.remote_fail_closed_hosts, &["kakapo"]);
                saw_comp_in_ctx = true;
                Ok(())
            },
        ).unwrap();
        assert!(saw_comp_in_ctx);
        assert!(res.teardown_checked);
        assert_eq!(res.dropped_locks, vec!["kakapo", "kakapo-gpu"]);
        assert_eq!(res.remaining_locks, vec!["release-build"]);
        assert!(!allocs_map(&conn, k_seq).contains_key("kakapo"));
        assert!(!allocs_map(&conn, k_seq).contains_key("kakapo-gpu"));
        manual_release(&mut conn, k_seq, true).unwrap();

        // Passing both kakapo,kakapo-gpu explicitly also succeeds atomically.
        let k_excl2 = acquire_now(
            &ws,
            &mut conn,
            &["release-build", "kakapo", "kakapo-gpu"],
            true,
            "agy",
            "k-excl2",
        );
        let res2 = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: k_excl2.ticket_seq, locks: lock_vec(&["kakapo", "kakapo-gpu"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap();
        assert_eq!(res2.dropped_locks, vec!["kakapo", "kakapo-gpu"]);
        assert_eq!(res2.remaining_locks, vec!["release-build"]);
        manual_release(&mut conn, k_excl2.ticket_seq, true).unwrap();

        // Dropping kakapo when only kakapo+kakapo-gpu remain is refused (non-empty remainder).
        insert_held_ticket(
            &conn, 31, my_pid, my_ticks,
            &["kakapo", "kakapo-gpu"], Some(&["kakapo", "kakapo-gpu"]), true,
            &[("kakapo", &[0, 1, 2]), ("kakapo-gpu", &[0])],
        );
        let rem_err = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 31, locks: lock_vec(&["kakapo"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap_err().to_string();
        assert!(rem_err.contains("cannot drop all remaining locks"), "got: {rem_err}");
        manual_release(&mut conn, 31, true).unwrap();

        // Partial-slot drop (1/3 kakapo) is refused fail-closed.
        insert_held_ticket(
            &conn, 32, sib2.pid, sib2.ticks,
            &["release-build", "kakapo"], Some(&["release-build", "kakapo"]), false,
            &[("release-build", &[0]), ("kakapo", &[0])],
        );
        let part_err = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 32, locks: lock_vec(&["kakapo"]), ready_file: None,
                container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap_err().to_string();
        assert!(part_err.contains("partial-slot"), "got: {part_err}");
        manual_release(&mut conn, 32, true).unwrap();

        // Full 3/3 kakapo with missing companion kakapo-gpu is refused fail-closed.
        insert_held_ticket(
            &conn, 33, sib2.pid, sib2.ticks,
            &["release-build", "kakapo"], Some(&["release-build", "kakapo"]), true,
            &[("release-build", &[0]), ("kakapo", &[0, 1, 2])],
        );
        let miss_comp_err = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 33, locks: lock_vec(&["kakapo"]), ready_file: None,
                container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap_err().to_string();
        assert!(miss_comp_err.contains("missing"), "got: {miss_comp_err}");
    }

    #[test]
    fn drop_refuses_all_is_ticket_fenced_variants_even_with_force() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();

        let cases: [(i64, Option<i64>, Option<&str>); 4] = [
            (40, Some(42), None),
            (41, None, Some(TEARDOWN_IN_PROGRESS_FENCE)),
            (42, None, Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE)),
            (43, Some(42), Some("remote cleanup unconfirmed")),
        ];
        for (seq, fenced_job_id, fence_reason) in cases {
            conn.execute("DELETE FROM resource_allocations", []).unwrap();
            conn.execute("DELETE FROM resource_tickets", []).unwrap();
            insert_held_ticket(
                &conn, seq, my_pid, my_ticks,
                &["release-build", "build"], Some(&["release-build", "build"]), false,
                &[("release-build", &[0]), ("build", &[0])],
            );
            conn.execute(
                "UPDATE resource_tickets SET fenced_job_id = ?1, fence_reason = ?2 WHERE seq = ?3",
                params![fenced_job_id, fence_reason, seq],
            )
            .unwrap();
            let err = drop_ticket_locks_with_teardown(
                &ws, &mut conn,
                DropOptions {
                    seq, locks: lock_vec(&["build"]), ready_file: None,
                    container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
                },
                |_, _, _| panic!("teardown hook must not run on fenced ticket #{seq}"),
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("fenced"), "seq={seq} got: {err}");
            assert!(allocs_map(&conn, seq).contains_key("build"));
        }
    }

    #[test]
    fn drop_teardown_runs_out_of_lock_and_handles_failures_races_and_reap() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let db_path = ws.db_path.clone();

        // 1. Out-of-lock proof + teardown failure leaves locks held and clears reservation.
        insert_held_ticket(
            &conn, 100, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        let mut writer_lock_free = false;
        let fail_err = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 100, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| {
                let mut c2 = Connection::open(&db_path).unwrap();
                c2.busy_timeout(Duration::from_millis(200)).unwrap();
                let tx = c2.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
                let tok: Option<String> = tx
                    .query_row(
                        "SELECT token FROM resource_partial_releases WHERE ticket_seq = 100",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .unwrap();
                assert!(tok.is_some(), "guarded dropping reservation must be visible during teardown");
                tx.execute(
                    "INSERT INTO events (kind, actor, summary, created_at) VALUES ('test.probe', 't', 'unlocked', '2026-12-31T00:00:00Z')",
                    [],
                ).unwrap();
                tx.commit().unwrap();
                writer_lock_free = true;
                Err("container still running on ostrich".to_string())
            },
        )
        .unwrap_err()
        .to_string();
        assert!(writer_lock_free, "SQLite writer lock must NOT be held during teardown check");
        assert!(fail_err.contains("container still running"), "got: {fail_err}");
        assert!(allocs_map(&conn, 100).contains_key("ostrich"), "failed teardown must keep lock held");
        assert!(partial_release_token(&conn, 100).is_none(), "failed teardown must clear reservation");

        // 2. Racing mark_ticket_teardown_in_progress during hook: drop aborts, ticket stays held & fenced.
        let race_fence = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 100, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| {
                let mut c2 = Connection::open(&db_path).unwrap();
                assert!(mark_ticket_teardown_in_progress(&mut c2, 100, my_pid).unwrap());
                // Ordinary release_ticket must also preserve held while reservation/fence active.
                release_ticket(&mut c2, 100).unwrap();
                // manual_release without --force must refuse while reservation active.
                assert!(manual_release(&mut c2, 100, false).is_err());
                Ok(())
            },
        )
        .unwrap_err()
        .to_string();
        assert!(race_fence.contains("fenced"), "got: {race_fence}");
        let (st, fj, fr) = ticket_state(&conn, 100);
        assert_eq!(st, "held");
        assert_eq!(fj, None);
        assert_eq!(fr.as_deref(), Some(TEARDOWN_IN_PROGRESS_FENCE));
        assert!(allocs_map(&conn, 100).contains_key("ostrich"));
        assert!(partial_release_token(&conn, 100).is_none());

        // 3. Racing fence_ticket_after_unconfirmed_teardown during hook.
        conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
        conn.execute("DELETE FROM resource_allocations", []).unwrap();
        insert_held_ticket(
            &conn, 101, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        let race_unconf = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 101, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |ws, _, _| {
                let mut c2 = Connection::open(&db_path).unwrap();
                fence_ticket_after_unconfirmed_teardown(
                    ws, &mut c2, 101, my_pid, &lock_vec(&["release-build", "ostrich"]), "agy", "ssh failed",
                ).unwrap();
                Ok(())
            },
        )
        .unwrap_err()
        .to_string();
        assert!(race_unconf.contains("fenced"), "got: {race_unconf}");
        assert_eq!(ticket_state(&conn, 101).0, "held");
        assert!(allocs_map(&conn, 101).contains_key("ostrich"));
        assert!(partial_release_token(&conn, 101).is_none());

        // 4. Racing manual_release(..., true) during hook: zero double-free, clean abort, token audited.
        conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
        conn.execute("DELETE FROM resource_allocations", []).unwrap();
        insert_held_ticket(
            &conn, 102, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        let mut captured_tok = String::new();
        let race_rel = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 102, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| {
                let mut c2 = Connection::open(&db_path).unwrap();
                captured_tok = partial_release_token(&c2, 102).unwrap();
                assert!(manual_release(&mut c2, 102, false).is_err());
                manual_release(&mut c2, 102, true).unwrap();
                Ok(())
            },
        )
        .unwrap_err()
        .to_string();
        assert!(race_rel.contains("no longer held"), "got: {race_rel}");
        assert_eq!(ticket_state(&conn, 102).0, "released");
        assert!(allocs_map(&conn, 102).is_empty());
        assert!(partial_release_token(&conn, 102).is_none());
        let rel_details: String = conn
            .query_row(
                "SELECT details_json FROM events WHERE kind = 'resource.release' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(rel_details.contains(&captured_tok));

        // 5. Racing release_ticket_after_confirmed_teardown during hook on fail-closed ostrich:
        //    must preserve reservation + allocations and fence (Review #6148 [BLOCKER 3]); Phase 2
        //    then sees the fence and aborts cleanly with zero double-free.
        conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
        conn.execute("DELETE FROM resource_allocations", []).unwrap();
        insert_held_ticket(
            &conn, 103, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        let race_conf = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 103, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| {
                let mut c2 = Connection::open(&db_path).unwrap();
                let outcome = release_ticket_after_confirmed_teardown(&mut c2, 103, my_pid).unwrap();
                assert_eq!(outcome, OrdinaryReleaseOutcome::PreservedActivePartialRelease);
                Ok(())
            },
        )
        .unwrap_err()
        .to_string();
        assert!(race_conf.contains("became fenced during teardown verification"), "got: {race_conf}");
        assert_eq!(ticket_state(&conn, 103).0, "held");
        assert!(allocs_map(&conn, 103).contains_key("ostrich"));
        assert!(allocs_map(&conn, 103).contains_key("release-build"));
        assert!(partial_release_token(&conn, 103).is_none());
        manual_release(&mut conn, 103, true).unwrap();

        // 6. Concurrent live reservation blocks second drop even with --force; replaced token preserved on abort.
        conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
        conn.execute("DELETE FROM resource_allocations", []).unwrap();
        insert_held_ticket(
            &conn, 104, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        let race_tok = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 104, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |ws, _, _| {
                let mut c2 = Connection::open(&db_path).unwrap();
                let err = drop_ticket_locks_with_teardown(
                    ws, &mut c2,
                    DropOptions {
                        seq: 104, locks: lock_vec(&["ostrich"]), ready_file: None,
                        container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
                    },
                    |_, _, _| panic!("second drop must not enter teardown hook"),
                ).unwrap_err().to_string();
                assert!(err.contains("already in progress"), "got: {err}");
                // Replace token to prove Phase 2 never clobbers another caller's token.
                c2.execute(
                    "UPDATE resource_partial_releases SET token = 'other-caller-token' WHERE ticket_seq = 104",
                    [],
                ).unwrap();
                Ok(())
            },
        )
        .unwrap_err()
        .to_string();
        assert!(race_tok.contains("cleared or replaced"), "got: {race_tok}");
        assert_eq!(partial_release_token(&conn, 104).as_deref(), Some("other-caller-token"));

        // 7. Dead-caller reservation blocks without --force, recovers with --force (still runs teardown!).
        conn.execute(
            "UPDATE resource_partial_releases SET caller_pid = 999999, caller_pid_start_ticks = 1 WHERE ticket_seq = 104",
            [],
        ).unwrap();
        let stale_err = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 104, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| panic!("stale reservation without --force must fail before teardown"),
        ).unwrap_err().to_string();
        assert!(stale_err.contains("stale partial release"), "got: {stale_err}");
        let mut recovered_hook = false;
        let rec = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 104, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: true, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| {
                recovered_hook = true;
                Ok(())
            },
        ).unwrap();
        assert!(recovered_hook);
        assert_eq!(rec.remaining_locks, vec!["release-build"]);
        assert!(partial_release_token(&conn, 104).is_none());

        // 8. guard_durable_cancel_for_pid escalates active reservation even with blank fence_reason.
        conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
        conn.execute("DELETE FROM resource_allocations", []).unwrap();
        insert_held_ticket(
            &conn, 105, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        conn.execute("UPDATE resource_tickets SET fence_reason = '' WHERE seq = 105", []).unwrap();
        conn.execute(
            "INSERT INTO resource_partial_releases (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (105, 'tok-105', '[\"ostrich\"]', ?1, ?2, '2026-12-31T00:00:00Z')",
            params![my_pid, my_ticks],
        ).unwrap();
        let outcome = release_ticket_once_inner(&mut conn, 105, None, Some(my_pid), None).unwrap();
        assert!(matches!(outcome, OrdinaryReleaseOutcome::CancelledRequiresTeardown));
        assert_eq!(ticket_state(&conn, 105).2.as_deref(), Some(TEARDOWN_IN_PROGRESS_FENCE));

        // 9. reap_dead_in_tx with active reservation: fail-closed -> supervisor died fence;
        //    corrupt dropping_resources_json -> fail-closed; hard-fenced -> keeps hard fence;
        //    CPU-only & previously-dropped-hardware tickets release cleanly!
        let run_reap = |conn: &mut Connection| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
            let _ = reap_dead_in_tx(&ws, &tx).unwrap();
            tx.commit().unwrap();
        };
        let reset_db = |conn: &Connection| {
            conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
            conn.execute("DELETE FROM resource_allocations", []).unwrap();
            conn.execute("DELETE FROM resource_tickets", []).unwrap();
        };

        reset_db(&conn);
        insert_held_ticket(
            &conn, 110, 999998, 1,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        conn.execute(
            "INSERT INTO resource_partial_releases (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (110, 'tok-110', '[\"ostrich\"]', 999998, 1, '2026-12-31T00:00:00Z')",
            [],
        ).unwrap();
        run_reap(&mut conn);
        assert_eq!(ticket_state(&conn, 110).0, "held");
        assert_eq!(ticket_state(&conn, 110).2.as_deref(), Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE));
        assert!(partial_release_token(&conn, 110).is_none());

        reset_db(&conn);
        insert_held_ticket(
            &conn, 111, 999997, 1,
            &["release-build", "build"], Some(&["release-build", "build"]), false,
            &[("release-build", &[0]), ("build", &[0])],
        );
        conn.execute(
            "INSERT INTO resource_partial_releases (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (111, 'tok-111', 'not-valid-json', 999997, 1, '2026-12-31T00:00:00Z')",
            [],
        ).unwrap();
        run_reap(&mut conn);
        assert_eq!(ticket_state(&conn, 111).0, "held");
        assert_eq!(ticket_state(&conn, 111).2.as_deref(), Some(SUPERVISOR_DIED_DURING_TEARDOWN_FENCE));
        assert!(partial_release_token(&conn, 111).is_none());

        reset_db(&conn);
        insert_held_ticket(
            &conn, 112, 999996, 1,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        conn.execute(
            "UPDATE resource_tickets SET fenced_job_id = 77, fence_reason = 'hard-fence' WHERE seq = 112",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO resource_partial_releases (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (112, 'tok-112', '[\"ostrich\"]', 999996, 1, '2026-12-31T00:00:00Z')",
            [],
        ).unwrap();
        run_reap(&mut conn);
        assert_eq!(ticket_state(&conn, 112).0, "held");
        assert_eq!(ticket_state(&conn, 112).1, Some(77));
        assert_eq!(ticket_state(&conn, 112).2.as_deref(), Some("hard-fence"));
        assert!(partial_release_token(&conn, 112).is_none());

        reset_db(&conn);
        insert_held_ticket(
            &conn, 113, 999995, 1,
            &["release-build", "build"], Some(&["release-build", "build"]), false,
            &[("release-build", &[0]), ("build", &[1])],
        );
        conn.execute(
            "INSERT INTO resource_partial_releases (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (113, 'tok-113', '[\"build\"]', 999995, 1, '2026-12-31T00:00:00Z')",
            [],
        ).unwrap();
        run_reap(&mut conn);
        assert_eq!(ticket_state(&conn, 113).0, "released");
        assert!(partial_release_token(&conn, 113).is_none());

        // Ticket 114 originally held ostrich, dropped it earlier, now has provisional fence on CPU-only build.
        reset_db(&conn);
        insert_held_ticket(
            &conn, 114, 999994, 1,
            &["release-build", "build", "ostrich"], Some(&["release-build", "build"]), false,
            &[("release-build", &[0]), ("build", &[2])],
        );
        conn.execute(
            "UPDATE resource_tickets SET fence_reason = ?1 WHERE seq = 114",
            params![TEARDOWN_IN_PROGRESS_FENCE],
        ).unwrap();
        run_reap(&mut conn);
        assert_eq!(ticket_state(&conn, 114).0, "released");
    }

    #[test]
    fn drop_verify_workload_teardown_mock_container_and_gpu_scoping() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let proc_root = tmp.path().join("proc");
        std::fs::create_dir_all(&proc_root).unwrap();
        let (_ws_tmp, ws, conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let log_file = tmp.path().join("mock.log");

        // Remote --container fails closed when still running.
        insert_held_ticket(
            &conn, 120, my_pid, my_ticks,
            &["release-build", "ostrich"], Some(&["release-build", "ostrich"]), false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        make_mock_exec(
            &bin, "ssh",
            &format!(
                "echo \"ssh $*\" >> '{}'\nprintf 'true\\n'",
                log_file.display()
            ),
        );
        let mut tools = TeardownTools::with_mock_dir(&bin, proc_root.clone());
        tools.ssh_bin = bin.join("ssh").to_string_lossy().into_owned();
        let mut dropped_slots = BTreeMap::new();
        dropped_slots.insert("ostrich".to_string(), vec![0]);
        let ctx_fail = DropTeardownContext {
            ticket_seq: 120,
            owner_pid: my_pid,
            dropped_resources: &lock_vec(&["ostrich"]),
            dropped_slots: &dropped_slots,
            remaining_resources: &lock_vec(&["release-build"]),
            container: Some("my-ctr"),
            remote_container_hosts: &lock_vec(&["ostrich"]),
            remote_fail_closed_hosts: &lock_vec(&["ostrich"]),
            local_has_container_target: false,
            local_fail_closed: false,
            local_fail_closed_remains: false,
            local_gpu_indices: &[],
            local_non_gpu_fail_closed_locks: &[],
            cooperative_surrender: false,
            ws_id: "ws-test",
            job_identity: None,
            verify_deadline: Instant::now() + Duration::from_millis(250),
        };
        assert!(verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_fail, &tools).is_err());

        // Dropping gpu0 while holding gpu0,gpu1 checks ONLY gpu0 and skips local labelled docker stop:
        // a live compute process on retained gpu1 (GPU-BBB) MUST NOT block dropping gpu0 (GPU-AAA).
        insert_held_ticket(
            &conn, 121, my_pid, my_ticks,
            &["gpu0", "gpu1"], Some(&["gpu0", "gpu1"]), false,
            &[("gpu0", &[0]), ("gpu1", &[0])],
        );
        let docker_log = tmp.path().join("docker.log");
        let nvidia_log = tmp.path().join("nvidia.log");
        make_mock_exec(
            &bin, "docker",
            &format!("echo \"docker $*\" >> '{}'\nexit 0", docker_log.display()),
        );
        make_mock_exec(
            &bin, "nvidia-smi",
            &format!(
                "echo \"nvidia-smi $*\" >> '{}'\ncase \"$*\" in *query-gpu=index,uuid*) echo '0, GPU-AAA'; echo '1, GPU-BBB' ;; *query-compute-apps=*) echo 'GPU-BBB, 4242, 1024' ;; *) ;; esac\nexit 0",
                nvidia_log.display()
            ),
        );
        let mut gpu_slots = BTreeMap::new();
        gpu_slots.insert("gpu0".to_string(), vec![0]);
        let ctx_gpu0 = DropTeardownContext {
            ticket_seq: 121,
            owner_pid: my_pid,
            dropped_resources: &lock_vec(&["gpu0"]),
            dropped_slots: &gpu_slots,
            remaining_resources: &lock_vec(&["gpu1"]),
            container: None,
            remote_container_hosts: &[],
            remote_fail_closed_hosts: &[],
            local_has_container_target: true,
            local_fail_closed: true,
            local_fail_closed_remains: true,
            local_gpu_indices: &[0],
            local_non_gpu_fail_closed_locks: &[],
            cooperative_surrender: false,
            ws_id: "ws-test",
            job_identity: None,
            verify_deadline: Instant::now() + Duration::from_secs(2),
        };
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_gpu0, &tools).is_ok(),
            "compute process on retained gpu1 (GPU-BBB) must not block dropping gpu0 (GPU-AAA)"
        );
        assert!(!docker_log.exists(), "must not stop labelled local containers while gpu1 remains held");
        let nlog = std::fs::read_to_string(&nvidia_log).unwrap();
        assert!(nlog.contains("query-gpu=index,uuid"), "got: {nlog}");
        assert!(nlog.contains("query-compute-apps="), "got: {nlog}");

        // Conversely, a live compute process on dropped gpu0 (GPU-AAA) MUST fail closed.
        make_mock_exec(
            &bin, "nvidia-smi",
            "case \"$*\" in *query-gpu=index,uuid*) echo '0, GPU-AAA'; echo '1, GPU-BBB' ;; *query-compute-apps=*) echo 'GPU-AAA, 424242, 1024' ;; *) ;; esac\nexit 0",
        );
        let ctx_gpu0_busy = DropTeardownContext {
            verify_deadline: Instant::now() + Duration::from_millis(250),
            ..ctx_gpu0.clone()
        };
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_gpu0_busy, &tools).is_err(),
            "live compute process on dropped gpu0 (GPU-AAA) must fail closed"
        );
    }

    #[test]
    fn hardened_nesting_checks_members_companions_and_release_build_single_spark_allowance() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let canonical_inner = ws
            .parse_resource_request(&lock_vec(&["release-build", "export-mem", "build", "sparks:1"]))
            .unwrap();

        let run_nest = |conn: &mut Connection, parsed: &ParsedResourceRequest, exclusive: bool| {
            let tx = conn.transaction().unwrap();
            let res = check_nesting_in_tx(&ws, &tx, parsed, exclusive, &BTreeMap::new()).unwrap();
            tx.commit().unwrap();
            res
        };
        let clear_tickets = |conn: &Connection| {
            conn.execute("DELETE FROM resource_allocations", []).unwrap();
            conn.execute("DELETE FROM resource_tickets", []).unwrap();
        };

        // Rejects 1/3 kakapo even with kakapo-gpu.
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "export-mem", "build", "kakapo", "kakapo-gpu"],
            Some(&["release-build", "export-mem", "build", "kakapo", "kakapo-gpu"]),
            false,
            &[("release-build", &[0]), ("export-mem", &[0]), ("build", &[0]), ("kakapo", &[0]), ("kakapo-gpu", &[0])],
        );
        assert!(matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Refused(m) if m.contains("1/3")));

        // Rejects 3/3 kakapo without kakapo-gpu.
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "export-mem", "build", "kakapo"],
            Some(&["release-build", "export-mem", "build", "kakapo"]),
            true,
            &[("release-build", &[0]), ("export-mem", &[0]), ("build", &[0]), ("kakapo", &[0, 1, 2])],
        );
        assert!(matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Refused(m) if m.contains("kakapo-gpu")));

        // Rejects 3/3 kakapo when kakapo-gpu is in granted_resources_json but missing from resource_allocations.
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "export-mem", "build", "kakapo", "kakapo-gpu"],
            Some(&["release-build", "export-mem", "build", "kakapo", "kakapo-gpu"]),
            true,
            &[("release-build", &[0]), ("export-mem", &[0]), ("build", &[0]), ("kakapo", &[0, 1, 2])],
        );
        assert!(matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Refused(m) if m.contains("kakapo-gpu")));

        // Rejects missing release-build or missing export-mem.
        for (missing, locks, allocs) in [
            (
                "release-build",
                vec!["export-mem", "build", "ostrich"],
                vec![("export-mem", &[0i64][..]), ("build", &[0][..]), ("ostrich", &[0][..])],
            ),
            (
                "export-mem",
                vec!["release-build", "build", "ostrich"],
                vec![("release-build", &[0i64][..]), ("build", &[0][..]), ("ostrich", &[0][..])],
            ),
        ] {
            clear_tickets(&conn);
            insert_held_ticket(&conn, 1, my_pid, my_ticks, &locks, Some(&locks), false, &allocs);
            assert!(
                matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Refused(m) if m.contains(missing)),
                "must refuse missing {missing}"
            );
        }

        // Allows canonical outer holding release-build,export-mem,build,kakapo(0..3),kakapo-gpu(0)
        // AND nested pass-through wrapper ticket, but refuses smuggling after export-mem is dropped.
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "export-mem", "build", "kakapo", "kakapo-gpu"],
            Some(&["release-build", "export-mem", "build", "kakapo", "kakapo-gpu"]),
            true,
            &[("release-build", &[0]), ("export-mem", &[0]), ("build", &[0]), ("kakapo", &[0, 1, 2]), ("kakapo-gpu", &[0])],
        );
        assert!(matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Enclosed { gate_seq: 1, .. }));

        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
             VALUES (2, '[\"release-build\",\"export-mem\",\"build\",\"kakapo\",\"kakapo-gpu\"]', '[\"release-build\",\"export-mem\",\"build\",\"kakapo\",\"kakapo-gpu\"]', 0, 0, 'held', ?1, ?2, 'agy', 'wrap', 1, '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
            params![my_pid, my_ticks],
        ).unwrap();
        assert!(matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Enclosed { .. }));

        // Drop export-mem from backing ticket #1 MUST be refused while pass-through wrapper #2 still borrows it.
        let drop_err = drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: 1, locks: lock_vec(&["export-mem"]), ready_file: None,
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).unwrap_err();
        assert!(
            drop_err.to_string().contains("#2") && drop_err.to_string().contains("export-mem"),
            "unexpected drop error: {drop_err:#}"
        );
        // After wrapper #2 exits, export-mem can drop; even if stale #2 metadata reappears,
        // backing ticket #1 no longer holds export-mem so smuggling stays impossible.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 2", []).unwrap();
        drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: 1, locks: lock_vec(&["export-mem"]), ready_file: None,
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).unwrap();
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
             VALUES (2, '[\"release-build\",\"export-mem\",\"build\",\"kakapo\",\"kakapo-gpu\"]', '[\"release-build\",\"export-mem\",\"build\",\"kakapo\",\"kakapo-gpu\"]', 0, 0, 'held', ?1, ?2, 'agy', 'wrap-stale', 1, '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
            params![my_pid, my_ticks],
        ).unwrap();
        assert!(matches!(run_nest(&mut conn, &canonical_inner, false), NestCheck::Refused(m) if m.contains("export-mem")));

        // Before build is dropped (outer holds release-build + build), inner dodo is REFUSED.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 2", []).unwrap();
        drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 1, locks: lock_vec(&["kakapo"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap();
        let req_dodo = ws.parse_resource_request(&lock_vec(&["dodo"])).unwrap();
        assert!(matches!(run_nest(&mut conn, &req_dodo, false), NestCheck::Refused(_)));

        // Drop build -> outer now holds ONLY ["release-build"].
        drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: 1, locks: lock_vec(&["build"]), ready_file: None,
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).unwrap();

        // Allowed single-Spark distribution acquisitions (NestCheck::Clean).
        for (label, locks, excl) in [
            ("ostrich", vec!["ostrich"], false),
            ("dodo excl", vec!["dodo"], true),
            ("kakapo excl", vec!["kakapo"], true),
            ("kakapo+gpu excl", vec!["kakapo", "kakapo-gpu"], true),
        ] {
            let parsed = ws.parse_resource_request(&lock_vec(&locks)).unwrap();
            assert!(
                matches!(run_nest(&mut conn, &parsed, excl), NestCheck::Clean),
                "{label} must be Clean under release-build-only outer lease"
            );
        }

        // Rejected under release-build-only outer lease.
        for (label, locks, excl) in [
            ("2 sparks", vec!["ostrich", "dodo"], false),
            ("counted pool", vec!["sparks:1"], false),
            ("non-excl kakapo", vec!["kakapo"], false),
            ("non-excl kakapo+gpu", vec!["kakapo", "kakapo-gpu"], false),
            ("companion-only kakapo-gpu", vec!["kakapo-gpu"], true),
            ("build", vec!["build"], false),
            ("export-mem", vec!["export-mem"], false),
            ("gpu0", vec!["gpu0"], false),
        ] {
            let parsed = ws.parse_resource_request(&lock_vec(&locks)).unwrap();
            assert!(
                matches!(run_nest(&mut conn, &parsed, excl), NestCheck::Refused(_)),
                "{label} must be Refused under release-build-only outer lease"
            );
        }
    }

    #[test]
    fn acceptance_gpu1_sparks4_not_hol_blocked_by_release_build_and_per_host_dist() {
        let (tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let sib_rb = LiveSibling::spawn();
        let sib_dist = LiveSibling::spawn();
        let sib_serve = LiveSibling::spawn();
        let sib_next_build = LiveSibling::spawn();

        // (a) Release build (separate sibling owner) holds release-build,export-mem,build,ostrich.
        let rb = acquire_now(
            &ws, &mut conn, &["release-build", "export-mem", "build", "ostrich"],
            false, "agy", "release-build",
        );
        let rb_seq = rb.ticket_seq;
        reassign_ticket_to_sibling(&conn, rb_seq, &sib_rb);
        let rb_rf = tmp.path().join("rb_ready.json");
        std::fs::write(
            &rb_rf,
            serde_json::json!({"ticket_seq": rb_seq, "pid": sib_rb.pid}).to_string(),
        )
        .unwrap();

        // (b) Per-host distribution targets ostrich,dodo,emu,kiwi one at a time.
        //     dodo, emu, kiwi each complete immediately; ostrich queues only on ostrich.
        for host in ["dodo", "emu", "kiwi"] {
            let d = acquire_now(&ws, &mut conn, &[host], true, "agy", &format!("dist-{host}"));
            manual_release(&mut conn, d.ticket_seq, true).unwrap();
        }
        // Queue a sibling waiting ONLY on ostrich.
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
             VALUES (700, '[\"ostrich\"]', 1, 0, 'queued', ?1, ?2, 'agy', 'dist-ostrich', '2026-12-31T00:00:00Z')",
            params![sib_dist.pid, sib_dist.ticks],
        ).unwrap();
        // Queue a sibling waiting on build,export-mem (blocked on export-mem).
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
             VALUES (701, '[\"build\",\"export-mem\"]', 0, 0, 'queued', ?1, ?2, 'agy', 'next-build', '2026-12-31T00:00:00Z')",
            params![sib_next_build.pid, sib_next_build.ticks],
        ).unwrap();

        // (c) gpu:1,sparks:4 MUST be immediately grantable on 4 other free Sparks (moa,rhea,cassowary,kakapo)
        //     with full 3/3 slots + GPU companions, despite release-build holding ostrich AND dist queued on ostrich!
        let tx = conn.unchecked_transaction().unwrap();
        let held = load_tickets_by_state_in_tx(&tx, "held").unwrap();
        let queued = load_tickets_by_state_in_tx(&tx, "queued").unwrap();
        let allocs = load_allocations_in_tx(&tx).unwrap();
        drop(tx);
        let serve_req = make_pool_ticket(
            702, &["gpu:1", "sparks:4"], "queued", sib_serve.pid, sib_serve.ticks,
            None, None, None, None,
        );
        // Even with 3 of the 7 remaining Sparks held (leaving exactly moa,rhea,cassowary,kakapo = 4),
        // gpu:1,sparks:4 must STILL grant immediately.
        let mut held_busy = held.clone();
        let mut allocs_busy = allocs.clone();
        for (idx, busy_host) in ["dodo", "emu", "kiwi"].into_iter().enumerate() {
            let s = 800 + idx as i64;
            let mut t = make_pool_ticket(s, &[busy_host], "held", sib_dist.pid, sib_dist.ticks, None, None, None, None);
            t.exclusive = true;
            held_busy.push(t);
            insert_alloc(&mut allocs_busy, s, busy_host, vec![0]);
        }
        let (chosen, _, _) = evaluate_grant_eligibility(
            &ws, serve_req.seq, &serve_req.resources, false, false, None, true, 10, false,
            &HashSet::new(), &held_busy, &queued, &allocs_busy, &BTreeMap::new(),
        )
        .expect("gpu:1,sparks:4 must be immediately grantable on moa,rhea,cassowary,kakapo");
        for expected in ["moa", "rhea", "cassowary", "kakapo"] {
            assert!(chosen.contains_key(expected), "expected {expected} in {chosen:?}");
        }
        assert_eq!(chosen["cassowary"], vec![0, 1, 2]);
        assert_eq!(chosen["cassowary-gpu"], vec![0]);
        assert_eq!(chosen["kakapo"], vec![0, 1, 2]);
        assert_eq!(chosen["kakapo-gpu"], vec![0]);
        assert!(chosen.contains_key("gpu0") || chosen.contains_key("gpu1"));

        // Dropping export-mem unblocks queued build,export-mem immediately.
        drop_ticket_locks(&ws, &mut conn, DropOptions {
            seq: rb_seq, locks: lock_vec(&["export-mem"]), ready_file: Some(&rb_rf),
            container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
        }).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let held2 = load_tickets_by_state_in_tx(&tx, "held").unwrap();
        let queued2 = load_tickets_by_state_in_tx(&tx, "queued").unwrap();
        let allocs2 = load_allocations_in_tx(&tx).unwrap();
        drop(tx);
        assert!(
            evaluate_grant_eligibility(
                &ws, 701, &lock_vec(&["build", "export-mem"]), false, false, None, true, 10, false,
                &HashSet::new(), &held2, &queued2, &allocs2, &BTreeMap::new(),
            )
            .is_some(),
            "build,export-mem must unblock immediately when release-build drops export-mem"
        );
        assert!(
            evaluate_grant_eligibility(
                &ws, 700, &lock_vec(&["ostrich"]), true, false, None, true, 10, false,
                &HashSet::new(), &held2, &queued2, &allocs2, &BTreeMap::new(),
            )
            .is_none(),
            "dist-ostrich must still wait until ostrich is dropped"
        );

        // Dropping ostrich unblocks dist-ostrich immediately while release-build,build stay held.
        drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: rb_seq, locks: lock_vec(&["ostrich"]), ready_file: Some(&rb_rf),
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(5),
            },
            |_, _, _| Ok(()),
        ).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let held3 = load_tickets_by_state_in_tx(&tx, "held").unwrap();
        let queued3 = load_tickets_by_state_in_tx(&tx, "queued").unwrap();
        let allocs3 = load_allocations_in_tx(&tx).unwrap();
        drop(tx);
        assert!(
            evaluate_grant_eligibility(
                &ws, 700, &lock_vec(&["ostrich"]), true, false, None, true, 10, false,
                &HashSet::new(), &held3, &queued3, &allocs3, &BTreeMap::new(),
            )
            .is_some(),
            "dist-ostrich must unblock immediately when release-build drops ostrich"
        );
    }

    #[test]
    fn blocker1_exec_and_hold_teardown_snapshot_remaining_allocs_after_drop() {
        let (tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let sib_b = LiveSibling::spawn();
        let clear_tickets = |conn: &Connection| {
            conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
            conn.execute("DELETE FROM resource_allocations", []).unwrap();
            conn.execute("DELETE FROM resource_tickets", []).unwrap();
        };
        let grant_b_gpu0 = |conn: &Connection| -> i64 {
            let b_seq: i64 = conn
                .query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM resource_tickets", [], |r| r.get(0))
                .unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            let held = load_tickets_by_state_in_tx(&tx, "held").unwrap();
            let queued = load_tickets_by_state_in_tx(&tx, "queued").unwrap();
            let allocs = load_allocations_in_tx(&tx).unwrap();
            drop(tx);
            let (chosen, _, _) = evaluate_grant_eligibility(
                &ws, b_seq, &lock_vec(&["gpu0"]), false, false, None, true, 10, false,
                &HashSet::new(), &held, &queued, &allocs, &BTreeMap::new(),
            )
            .expect("gpu0 must be immediately grantable to B after A drops gpu0");
            assert_eq!(chosen.get("gpu0"), Some(&vec![0i64]));
            insert_held_ticket(
                conn, b_seq, sib_b.pid, sib_b.ticks,
                &["gpu0"], Some(&["gpu0"]), false, &[("gpu0", &[0])],
            );
            b_seq
        };

        let mock_bin = tmp.path().join("mock-bin-b1");
        std::fs::create_dir_all(&mock_bin).unwrap();
        let proc_root = tmp.path().join("proc-b1");
        let nvidia_log = tmp.path().join("nvidia-b1.log");
        let docker_log = tmp.path().join("docker-b1.log");
        let a_stopped = tmp.path().join("a-stopped");
        let a_cid = "a".repeat(64);
        let b_cid = "b".repeat(64);
        std::fs::create_dir_all(proc_root.join("555555")).unwrap();
        std::fs::create_dir_all(proc_root.join("666666")).unwrap();
        std::fs::write(
            proc_root.join("555555/cgroup"),
            format!("0::/system.slice/docker-{b_cid}.scope\n"),
        )
        .unwrap();
        std::fs::write(
            proc_root.join("666666/cgroup"),
            format!("0::/system.slice/docker-{a_cid}.scope\n"),
        )
        .unwrap();

        make_mock_exec(
            &mock_bin,
            "nvidia-smi",
            &format!(
                r#"echo "$*" >> {nvidia_log}
case "$*" in
  *query-gpu=index,uuid*)
    echo '0, GPU-AAA'
    echo '1, GPU-BBB'
    ;;
  *query-compute-apps=*)
    echo 'GPU-AAA, 555555, 2048'
    ;;
esac
exit 0"#,
                nvidia_log = crate::tmux::shell_quote(&nvidia_log.display().to_string()),
            ),
        );
        make_mock_exec(
            &mock_bin,
            "docker",
            &format!(
                r#"echo "$*" >> {docker_log}
case "$*" in
  *" ps "*)
    exit 0
    ;;
  *" inspect "*)
    case "$*" in
      *DeviceRequests*)
        case "$*" in
          *{b_cid}*)
            echo '/job-b|no||[{{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-AAA"]}}]'
            ;;
          *{a_cid}*)
            echo '/job-a|no||[{{"Driver":"cdi","Count":0,"DeviceIDs":["nvidia.com/gpu=GPU-BBB"]}}]'
            ;;
        esac
        ;;
      *State.Running*)
        if [ -f {a_stopped} ] && echo "$*" | grep -q {a_cid}; then
          echo "false"
        else
          echo "true"
        fi
        ;;
      *)
        echo "false"
        ;;
    esac
    ;;
  *" stop "*)
    if echo "$*" | grep -q {a_cid}; then
      touch {a_stopped}
    fi
    ;;
esac
exit 0"#,
                docker_log = crate::tmux::shell_quote(&docker_log.display().to_string()),
                a_cid = a_cid,
                b_cid = b_cid,
                a_stopped = crate::tmux::shell_quote(&a_stopped.display().to_string()),
            ),
        );
        let tools = TeardownTools::with_mock_dir(&mock_bin, proc_root.clone());

        let wait_for_file = |path: &Path| {
            let dl = Instant::now() + Duration::from_secs(5);
            while !path.is_file() {
                assert!(Instant::now() < dl, "timed out waiting for {}", path.display());
                thread::sleep(Duration::from_millis(15));
            }
        };

        // Case 1: `exec` timeout after A drops `gpu0` (retains `build`) and B acquires `gpu0`.
        {
            let ready_exec = tmp.path().join("exec-ready");
            let ws_w = ws.clone();
            let tools_w = tools.clone();
            let captured = std::sync::Arc::new(std::sync::Mutex::new(None));
            let captured_w = captured.clone();
            let sig = std::sync::Arc::new(AtomicI32::new(0));
            let sig_w = sig.clone();
            let cmd_str = format!("echo ready > {}; sleep 5", crate::tmux::shell_quote(&ready_exec.display().to_string()));
            let worker = thread::spawn(move || {
                let mut wconn = open_workspace_db(&ws_w).unwrap();
                exec_with_locks_with_teardown(
                    &ws_w,
                    &mut wconn,
                    ExecOptions {
                        locks: lock_vec(&["gpu0", "build"]),
                        prefer: None,
                        pool_allow: Vec::new(),
                        exclusive: false,
                        wait_secs: 5,
                        wait_deadline: None,
                        max_run_secs: Some(2),
                        no_backfill: false,
                        stop_grace_secs: 2,
                        is_gate: false,
                        preflight: None,
                        preflight_at_grant: false,
                        preflight_timeout_secs: 5,
                        owner: "agy",
                        task: Some("b1-exec"),
                        branch: None,
                        sha: None,
                        nice: None,
                        wait_fenced: false,
                        allow_drained: false,
                        command: vec!["sh".into(), "-c".into(), cmd_str],
                    },
                    &sig_w,
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    |w, c, ctx| {
                        *captured_w.lock().unwrap() = Some((
                            ctx.ticket_seq,
                            ctx.resources.to_vec(),
                            ctx.allocated_slots.clone(),
                        ));
                        verify_and_stop_workload_teardown_with_tools(w, c, ctx, &tools_w)
                    },
                )
            });

            wait_for_file(&ready_exec);
            let a_seq: i64 = conn
                .query_row(
                    "SELECT seq FROM resource_tickets WHERE state = 'held' AND task = 'b1-exec'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            drop_ticket_locks_with_teardown(
                &ws,
                &mut conn,
                DropOptions {
                    seq: a_seq,
                    locks: lock_vec(&["gpu0"]),
                    ready_file: None,
                    container: None,
                    surrender: false,
                    force: false,
                    verify_budget: Duration::from_secs(2),
                },
                |_, _, _| Ok(()),
            )
            .unwrap();
            let b_seq = grant_b_gpu0(&conn);

            let rc = worker.join().unwrap().unwrap();
            assert_eq!(rc, EXIT_MAX_RUN_OVERRAN);
            let (cap_seq, cap_res, cap_slots) = captured.lock().unwrap().clone().expect("exec verify_teardown called");
            assert_eq!(cap_seq, a_seq);
            assert_eq!(cap_res, vec!["build".to_string()]);
            assert_eq!(cap_slots.get("build"), Some(&vec![0i64]));
            assert!(!cap_slots.contains_key("gpu0"));
            assert!(!nvidia_log.exists(), "exec teardown must not query nvidia-smi after dropping gpu0");
            let dlog = std::fs::read_to_string(&docker_log).unwrap_or_default();
            assert!(!dlog.contains(" stop "), "exec teardown must not stop B's container: {dlog}");
            let b_state: String = conn
                .query_row(
                    "SELECT state FROM resource_tickets WHERE seq = ?1",
                    params![b_seq],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(b_state, "held");
            assert_eq!(allocs_map(&conn, b_seq).get("gpu0"), Some(&vec![0i64]));
            manual_release(&mut conn, b_seq, true).unwrap();
        }

        // Case 2: `hold` timeout AND `hold` signaled paths after A drops `gpu0` (retains `build`) and B acquires `gpu0`.
        for (label, max_run, send_sigterm) in [("b1-hold-timeout", Some(2u64), false), ("b1-hold-sigterm", None, true)] {
            let _ = std::fs::remove_file(&nvidia_log);
            let _ = std::fs::remove_file(&docker_log);
            let ready_hold = tmp.path().join(format!("{label}.ready.json"));
            let ready_hold_w = ready_hold.clone();
            let ws_w = ws.clone();
            let tools_w = tools.clone();
            let captured = std::sync::Arc::new(std::sync::Mutex::new(None));
            let captured_w = captured.clone();
            let sig = std::sync::Arc::new(AtomicI32::new(0));
            let sig_w = sig.clone();
            let worker = thread::spawn(move || {
                let mut wconn = open_workspace_db(&ws_w).unwrap();
                hold_locks_with_teardown(
                    &ws_w,
                    &mut wconn,
                    HoldOptions {
                        locks: lock_vec(&["gpu0", "build"]),
                        pool: None,
                        prefer: None,
                        pool_allow: Vec::new(),
                        fallback: Vec::new(),
                        probe_ssh: false,
                        exclusive: false,
                        wait_secs: 5,
                        wait_deadline: None,
                        max_run_secs: max_run,
                        stop_grace_secs: 2,
                        is_gate: false,
                        ready_file: Some(&ready_hold_w),
                        container: None,
                        owner: "agy",
                        task: Some(label),
                        branch: None,
                        sha: None,
                        wait_fenced: false,
                        allow_drained: false,
                    },
                    &sig_w,
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    |w, c, ctx| {
                        *captured_w.lock().unwrap() = Some((
                            ctx.ticket_seq,
                            ctx.resources.to_vec(),
                            ctx.allocated_slots.clone(),
                        ));
                        if send_sigterm {
                            // Simulate the local `build` partial-release drop settling during
                            // teardown so final release proceeds cleanly (unresolved partial
                            // releases now stay preserved regardless of lock policy).
                            let _ = c.execute(
                                "DELETE FROM resource_partial_releases WHERE ticket_seq = ?1 AND token = 'tok-hold-sig'",
                                params![ctx.ticket_seq],
                            );
                        }
                        verify_and_stop_workload_teardown_with_tools(w, c, ctx, &tools_w)
                    },
                )
            });

            wait_for_file(&ready_hold);
            let rf_json: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&ready_hold).unwrap()).unwrap();
            let a_seq = rf_json["ticket_seq"].as_i64().unwrap();
            drop_ticket_locks_with_teardown(
                &ws,
                &mut conn,
                DropOptions {
                    seq: a_seq,
                    locks: lock_vec(&["gpu0"]),
                    ready_file: Some(&ready_hold),
                    container: None,
                    surrender: false,
                    force: false,
                    verify_budget: Duration::from_secs(2),
                },
                |_, _, _| Ok(()),
            )
            .unwrap();
            let b_seq = grant_b_gpu0(&conn);
            if send_sigterm {
                // Insert a valid pending partial-release reservation on retained `build` so
                // `hold`'s clean-exit path escalates through `CancelledRequiresTeardown` ->
                // `finalize_teardown_or_fence` (line 9971) with `signaled: true`.
                conn.execute(
                    "INSERT INTO resource_partial_releases
                        (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
                     VALUES (?1, 'tok-hold-sig', '[\"build\"]', ?2, ?3, '2026-12-31T00:00:00Z')",
                    params![a_seq, my_pid, my_ticks],
                )
                .unwrap();
                sig.store(libc::SIGTERM, Ordering::SeqCst);
            }

            let rc = worker.join().unwrap().unwrap();
            if send_sigterm {
                assert_eq!(rc, 128 + libc::SIGTERM);
            } else {
                assert_eq!(rc, EXIT_MAX_RUN_OVERRAN);
            }
            let (cap_seq, cap_res, cap_slots) = captured.lock().unwrap().clone().expect("hold verify_teardown called");
            assert_eq!(cap_seq, a_seq, "{label}");
            assert_eq!(cap_res, vec!["build".to_string()], "{label}");
            assert_eq!(cap_slots.get("build"), Some(&vec![0i64]), "{label}");
            assert!(!cap_slots.contains_key("gpu0"), "{label}");
            assert!(!nvidia_log.exists(), "{label}: must not query nvidia-smi after dropping gpu0");
            let dlog = std::fs::read_to_string(&docker_log).unwrap_or_default();
            assert!(!dlog.contains(" stop "), "{label}: must not stop B's container: {dlog}");
            assert_eq!(allocs_map(&conn, b_seq).get("gpu0"), Some(&vec![0i64]), "{label}");
            if send_sigterm {
                let st_a: String = conn
                    .query_row("SELECT state FROM resource_tickets WHERE seq = ?1", params![a_seq], |r| r.get(0))
                    .unwrap();
                assert_eq!(st_a, "released", "{label}: clean sigterm teardown must release A");
            } else {
                let (st_a, fence_a): (String, Option<String>) = conn
                    .query_row("SELECT state, fence_reason FROM resource_tickets WHERE seq = ?1", params![a_seq], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap();
                assert_eq!(st_a, "held", "{label}: hold overrun with live caller must stay fenced");
                assert!(fence_a.is_some(), "{label}: expected fence_reason on overrun");
                assert_eq!(
                    allocs_map(&conn, a_seq).keys().cloned().collect::<Vec<_>>(),
                    vec!["build".to_string()],
                    "{label}: fenced ticket must retain ONLY remaining build lock, never dropped gpu0"
                );
                manual_release(&mut conn, a_seq, true).unwrap();
            }
            manual_release(&mut conn, b_seq, true).unwrap();
        }

        // Case 3: A holds `gpu0,gpu1`, drops `gpu0` (retains `gpu1`), B acquires `gpu0` with live container
        // `b_cid` (even if also visible on GPU-BBB), while A has `a_cid` on `gpu1`. A's teardown MUST stop
        // ONLY `a_cid` and leave `b_cid` and B's `gpu0` lease untouched.
        {
            let _ = std::fs::remove_file(&nvidia_log);
            let _ = std::fs::remove_file(&docker_log);
            let _ = std::fs::remove_file(&a_stopped);
            make_mock_exec(
                &mock_bin,
                "nvidia-smi",
                &format!(
                    r#"echo "$*" >> {nvidia_log}
case "$*" in
  *query-gpu=index,uuid*)
    echo '0, GPU-AAA'
    echo '1, GPU-BBB'
    ;;
  *query-compute-apps=*)
    echo 'GPU-AAA, 555555, 2048'
    if [ ! -f {a_stopped} ]; then
      echo 'GPU-BBB, 555555, 512'
      echo 'GPU-BBB, 666666, 1024'
    fi
    ;;
esac
exit 0"#,
                    nvidia_log = crate::tmux::shell_quote(&nvidia_log.display().to_string()),
                    a_stopped = crate::tmux::shell_quote(&a_stopped.display().to_string()),
                ),
            );
            let a_grant = acquire_now(&ws, &mut conn, &["gpu0", "gpu1"], false, "agy", "a-dual-gpu");
            drop_ticket_locks_with_teardown(
                &ws,
                &mut conn,
                DropOptions {
                    seq: a_grant.ticket_seq,
                    locks: lock_vec(&["gpu0"]),
                    ready_file: None,
                    container: None,
                    surrender: false,
                    force: false,
                    verify_budget: Duration::from_secs(2),
                },
                |_, _, _| Ok(()),
            )
            .unwrap();
            let b_seq = grant_b_gpu0(&conn);

            finalize_teardown_or_fence(
                &ws,
                &mut conn,
                TeardownSpec {
                    ticket_seq: a_grant.ticket_seq,
                    owner_pid: a_grant.pid,
                    owner: "agy",
                    container: None,
                    container_binding: None,
                    escalated_sigkill: false,
                    overran: true,
                    signaled: false,
                    verify_budget: Duration::from_secs(3),
                    extra_fence_reason: None,
                },
                |w, c, ctx| {
                    assert_eq!(ctx.resources, &["gpu1".to_string()]);
                    assert_eq!(ctx.allocated_slots.len(), 1);
                    assert!(ctx.allocated_slots.contains_key("gpu1"));
                    verify_and_stop_workload_teardown_with_tools(w, c, ctx, &tools)
                },
            );
            let dlog = std::fs::read_to_string(&docker_log).unwrap_or_default();
            assert!(dlog.contains(&format!("stop {a_cid}")) || dlog.contains(&a_cid), "expected A's container stop: {dlog}");
            let stop_lines: Vec<&str> = dlog.lines().filter(|l| l.contains(" stop ")).collect();
            assert!(
                stop_lines.iter().all(|l| !l.contains(&b_cid)),
                "must NEVER stop B's container on unowned gpu0: {stop_lines:?}"
            );
            assert_eq!(allocs_map(&conn, b_seq).get("gpu0"), Some(&vec![0i64]));
            manual_release(&mut conn, b_seq, true).unwrap();
        }

        // Case 4: Reassignment, snapshot failure (empty resource_allocations on non-nested held ticket),
        // and corrupt `resource_partial_releases` all fail closed.
        {
            // 4a: Reassigned PID -> verify_teardown never called, ticket stays held.
            let r_grant = acquire_now(&ws, &mut conn, &["gpu1"], false, "agy", "a-reassigned");
            reassign_ticket_to_sibling(&conn, r_grant.ticket_seq, &sib_b);
            let mut called = false;
            finalize_teardown_or_fence(
                &ws,
                &mut conn,
                TeardownSpec {
                    ticket_seq: r_grant.ticket_seq,
                    owner_pid: my_pid,
                    owner: "agy",
                    container: None,
                    container_binding: None,
                    escalated_sigkill: false,
                    overran: true,
                    signaled: false,
                    verify_budget: Duration::from_secs(2),
                    extra_fence_reason: None,
                },
                |_, _, _| {
                    called = true;
                    Ok(())
                },
            );
            assert!(!called, "must not run verify_teardown when ownership was reassigned");
            manual_release(&mut conn, r_grant.ticket_seq, true).unwrap();

            // 4b: Missing resource_allocations on non-nested held ticket -> fail closed, never invoke verify_teardown or release.
            clear_tickets(&conn);
            insert_held_ticket(&conn, 91, my_pid, my_ticks, &["gpu0", "build"], Some(&["gpu0", "build"]), false, &[]);
            let mut called_missing = false;
            finalize_teardown_or_fence(
                &ws,
                &mut conn,
                TeardownSpec {
                    ticket_seq: 91,
                    owner_pid: my_pid,
                    owner: "agy",
                    container: None,
                    container_binding: None,
                    escalated_sigkill: false,
                    overran: true,
                    signaled: false,
                    verify_budget: Duration::from_secs(2),
                    extra_fence_reason: None,
                },
                |_, _, _| {
                    called_missing = true;
                    Ok(())
                },
            );
            assert!(!called_missing, "must fail closed without running verify_teardown on snapshot error");
            let state_91: String = conn
                .query_row("SELECT state FROM resource_tickets WHERE seq = 91", [], |r| r.get(0))
                .unwrap();
            assert_eq!(state_91, "held");

            // 4c: Corrupt resource_partial_releases -> ticket fenced fail-closed even when verify_teardown returns Ok.
            clear_tickets(&conn);
            insert_held_ticket(&conn, 92, my_pid, my_ticks, &["gpu1"], Some(&["gpu1"]), false, &[("gpu1", &[0])]);
            conn.execute(
                "INSERT INTO resource_partial_releases
                    (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
                 VALUES (92, 'tok-corrupt', '{not-json', ?1, ?2, '2026-12-31T00:00:00Z')",
                params![my_pid, my_ticks],
            )
            .unwrap();
            finalize_teardown_or_fence(
                &ws,
                &mut conn,
                TeardownSpec {
                    ticket_seq: 92,
                    owner_pid: my_pid,
                    owner: "agy",
                    container: None,
                    container_binding: None,
                    escalated_sigkill: false,
                    overran: true,
                    signaled: false,
                    verify_budget: Duration::from_secs(2),
                    extra_fence_reason: None,
                },
                |_, _, _| Ok(()),
            );
            let (state_92, fence_92): (String, Option<String>) = conn
                .query_row(
                    "SELECT state, fence_reason FROM resource_tickets WHERE seq = 92",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(state_92, "held");
            assert!(
                fence_92.as_deref().unwrap_or("").contains("corrupt resource_partial_releases"),
                "unexpected fence_reason: {fence_92:?}"
            );
        }
    }

    #[test]
    fn blocker2_transitive_borrowers_pending_drop_nesting_and_grant_revalidation() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let sib = LiveSibling::spawn();
        let run_nest = |conn: &mut Connection, parsed: &ParsedResourceRequest, exclusive: bool| {
            let tx = conn.transaction().unwrap();
            let res = check_nesting_in_tx(&ws, &tx, parsed, exclusive, &BTreeMap::new()).unwrap();
            tx.commit().unwrap();
            res
        };
        let clear_tickets = |conn: &Connection| {
            conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
            conn.execute("DELETE FROM resource_allocations", []).unwrap();
            conn.execute("DELETE FROM resource_tickets", []).unwrap();
        };

        let insert_nested_held = |conn: &Connection, seq: i64, gate_seq: i64, resources: &[&str]| {
            let j = serde_json::to_string(resources).unwrap();
            conn.execute(
                "INSERT INTO resource_tickets
                    (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
                 VALUES (?1, ?2, ?2, 0, 0, 'held', ?3, ?4, 'agy', 'nested-child', ?5, '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
                params![seq, j, my_pid, my_ticks, gate_seq],
            )
            .unwrap();
        };

        // 1. Already-held overlapping nested borrowers: direct 1-hop, 2-hop transitive (disjoint middle),
        //    and companion overlap (drop kakapo while child borrows kakapo-gpu).
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "export-mem", "build", "ostrich"],
            Some(&["release-build", "export-mem", "build", "ostrich"]),
            false,
            &[("release-build", &[0]), ("export-mem", &[0]), ("build", &[0]), ("ostrich", &[0])],
        );
        // 1a: Direct 1-hop borrower on ostrich.
        insert_nested_held(&conn, 2, 1, &["ostrich"]);
        let err_1hop = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 1, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap_err();
        assert!(err_1hop.to_string().contains("#2") && err_1hop.to_string().contains("ostrich"), "{err_1hop:#}");

        // 1b: 2-hop transitive borrower (#3 under #2 where #2 borrows only `build`, #3 borrows `ostrich`).
        conn.execute("DELETE FROM resource_tickets WHERE seq = 2", []).unwrap();
        insert_nested_held(&conn, 2, 1, &["build"]);
        insert_nested_held(&conn, 3, 2, &["ostrich"]);
        let err_2hop = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 1, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap_err();
        assert!(err_2hop.to_string().contains("#3") && err_2hop.to_string().contains("ostrich"), "{err_2hop:#}");

        // 1c: Companion overlap (backing holds kakapo(0..3)+kakapo-gpu(0), child borrows kakapo-gpu, drop kakapo).
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "build", "kakapo", "kakapo-gpu"],
            Some(&["release-build", "build", "kakapo", "kakapo-gpu"]),
            true,
            &[("release-build", &[0]), ("build", &[0]), ("kakapo", &[0, 1, 2]), ("kakapo-gpu", &[0])],
        );
        insert_nested_held(&conn, 2, 1, &["kakapo-gpu"]);
        let err_comp = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 1, locks: lock_vec(&["kakapo"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap_err();
        assert!(err_comp.to_string().contains("#2") && err_comp.to_string().contains("kakapo-gpu"), "{err_comp:#}");

        // 2. New overlapping nested borrower during unlocked teardown window:
        //    - excluded by check_nesting_in_tx (including corrupt dropping_resources_json fail-closed);
        //    - caught by Phase 2 revalidation if inserted before Phase 2.
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["release-build", "export-mem", "build", "ostrich"],
            Some(&["release-build", "export-mem", "build", "ostrich"]),
            false,
            &[("release-build", &[0]), ("export-mem", &[0]), ("build", &[0]), ("ostrich", &[0])],
        );
        let req_ostrich = ws.parse_resource_request(&lock_vec(&["ostrich"])).unwrap();
        let req_sparks1 = ws.parse_resource_request(&lock_vec(&["sparks:1"])).unwrap();
        let err_p2 = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_w, c, _ctx| {
                // Separate connection sees Phase 1 pending reservation.
                let mut c2 = open_workspace_db(&ws).unwrap();
                assert!(
                    matches!(run_nest(&mut c2, &req_ostrich, false), NestCheck::Refused(_)),
                    "check_nesting_in_tx must exclude pending-drop ostrich"
                );
                assert!(
                    matches!(run_nest(&mut c2, &req_sparks1, false), NestCheck::Refused(_)),
                    "check_nesting_in_tx must exclude pending-drop ostrich from sparks:1"
                );
                // Force-insert an overlapping held borrower to exercise Phase 2 revalidation.
                insert_nested_held(c, 9, 1, &["ostrich"]);
                Ok(())
            },
        )
        .unwrap_err();
        assert!(err_p2.to_string().contains("#9") && err_p2.to_string().contains("ostrich"), "{err_p2:#}");
        assert!(allocs_map(&conn, 1).contains_key("ostrich"), "Phase 2 abort must keep ostrich allocated");
        let pr_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM resource_partial_releases WHERE ticket_seq = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pr_count, 0, "Phase 2 abort must clear own reservation");

        // Corrupt dropping_resources_json must fail closed in check_nesting_in_tx.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 9", []).unwrap();
        conn.execute(
            "INSERT INTO resource_partial_releases
                (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (1, 'tok-bad', '{bad-json', ?1, ?2, '2026-12-31T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        let req_build = ws.parse_resource_request(&lock_vec(&["build"])).unwrap();
        assert!(
            matches!(run_nest(&mut conn, &req_build, false), NestCheck::Refused(m) if m.contains("corrupt dropping_resources_json")),
            "corrupt dropping_resources_json must fail closed in check_nesting_in_tx"
        );
        conn.execute("DELETE FROM resource_partial_releases WHERE ticket_seq = 1", []).unwrap();

        // 3. Queued nested child with cached `inherited_concrete`:
        //    - held back during pending drop (remains 'queued');
        //    - grants cleanly if drop fails/rolls back;
        //    - after drop commits, refused fail-closed, flipped to 'released', and unrelated waiter grants cleanly.
        let insert_queued = |conn: &Connection, seq: i64, resources: &[&str], gate_seq: Option<i64>, pid: i64, ticks: i64| {
            let j = serde_json::to_string(resources).unwrap();
            conn.execute(
                "INSERT INTO resource_tickets
                    (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at)
                 VALUES (?1, ?2, 0, 0, 'queued', ?3, ?4, 'agy', 'queued-child', ?5, '2026-12-31T00:00:00Z')",
                params![seq, j, pid, ticks, gate_seq],
            )
            .unwrap();
        };
        let cached_inherited = lock_vec(&["build", "export-mem", "ostrich", "release-build"]);
        let canonical_nested = lock_vec(&["release-build", "export-mem", "build", "sparks:1"]);
        insert_queued(&conn, 4, &["release-build", "export-mem", "build", "sparks:1"], Some(1), my_pid, my_ticks);
        let rollback_err = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_w, _c, _ctx| {
                let mut c2 = open_workspace_db(&ws).unwrap();
                let (grant_opt, _) = try_grant_ticket_with_opts(
                    &ws, &mut c2, 4, &canonical_nested, &[], false, false, None, false, 10, false,
                    &HashSet::from([1]), Some(1), &cached_inherited, None,
                )
                .expect("pending drop must hold back queued child, not error");
                assert!(grant_opt.is_none(), "queued nested child must NOT grant during pending drop");
                let st: String = c2.query_row("SELECT state FROM resource_tickets WHERE seq = 4", [], |r| r.get(0)).unwrap();
                assert_eq!(st, "queued");
                Err("simulated busy gpu".to_string())
            },
        )
        .unwrap_err();
        assert!(rollback_err.to_string().contains("simulated busy gpu"));

        // After rollback cleared reservation, child #4 grants cleanly.
        let (grant_after_rollback, _) = try_grant_ticket_with_opts(
            &ws, &mut conn, 4, &canonical_nested, &[], false, false, None, false, 10, false,
            &HashSet::from([1]), Some(1), &cached_inherited, None,
        )
        .unwrap();
        assert!(grant_after_rollback.is_some(), "child #4 must grant after pending drop rolls back");
        conn.execute("DELETE FROM resource_tickets WHERE seq = 4", []).unwrap();

        // Queue child #5 (with stale cached `inherited_concrete`) and unrelated waiter #6 on `ostrich`.
        insert_queued(&conn, 5, &["release-build", "export-mem", "build", "sparks:1"], Some(1), my_pid, my_ticks);
        insert_queued(&conn, 6, &["ostrich"], None, sib.pid, sib.ticks);

        // Commit the drop of `ostrich` on #1.
        drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: None,
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap();

        // Child #5 must fail closed and flip to 'released' (never granting unbacked or wedging FIFO).
        let err_stale_grant = try_grant_ticket_with_opts(
            &ws, &mut conn, 5, &canonical_nested, &[], false, false, None, false, 10, false,
            &HashSet::from([1]), Some(1), &cached_inherited, None,
        )
        .unwrap_err();
        assert!(err_stale_grant.to_string().contains("ostrich"), "{err_stale_grant:#}");
        let st5: String = conn.query_row("SELECT state FROM resource_tickets WHERE seq = 5", [], |r| r.get(0)).unwrap();
        assert_eq!(st5, "released");

        // Unrelated waiter #6 grants cleanly on `ostrich`.
        let (grant_6, _) = try_grant_ticket_with_opts(
            &ws, &mut conn, 6, &lock_vec(&["ostrich"]), &[], false, false, None, false, 10, false,
            &HashSet::new(), None, &[], None,
        )
        .unwrap();
        assert!(grant_6.is_some(), "unrelated waiter #6 must grant cleanly without FIFO wedge");
        manual_release(&mut conn, 6, true).unwrap();

        // 4. Disjoint sibling borrower: child #2 borrows only `["build"]` while parent #1 drops `ostrich` and `gpu0`.
        clear_tickets(&conn);
        insert_held_ticket(
            &conn, 1, my_pid, my_ticks,
            &["gpu0", "release-build", "build", "ostrich"],
            Some(&["gpu0", "release-build", "build", "ostrich"]),
            false,
            &[("gpu0", &[0]), ("release-build", &[0]), ("build", &[0]), ("ostrich", &[0])],
        );
        insert_nested_held(&conn, 2, 1, &["build"]);
        let d_ostrich = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 1, locks: lock_vec(&["ostrich"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(2),
            },
            |_, _, ctx| {
                assert_eq!(ctx.remaining_resources.len(), 3);
                assert!(ctx.remaining_resources.iter().any(|r| r == "gpu0"));
                assert!(ctx.remaining_resources.iter().any(|r| r == "build"));
                assert!(ctx.remaining_resources.iter().any(|r| r == "release-build"));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(d_ostrich.dropped_locks, vec!["ostrich"]);
        let d_gpu0 = drop_ticket_locks_with_teardown(
            &ws, &mut conn,
            DropOptions {
                seq: 1, locks: lock_vec(&["gpu0"]), ready_file: None,
                container: None, surrender: false, force: false, verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap();
        assert_eq!(d_gpu0.dropped_locks, vec!["gpu0"]);
        let st2: String = conn.query_row("SELECT state FROM resource_tickets WHERE seq = 2", [], |r| r.get(0)).unwrap();
        assert_eq!(st2, "held", "disjoint sibling borrower #2 must remain held and unaffected");
        assert_eq!(allocs_map(&conn, 1).keys().cloned().collect::<Vec<_>>(), vec!["build", "release-build"]);
    }

    #[test]
    fn blocker3_unverified_partial_release_and_cooperative_surrender() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let mock_tmp = tempfile::TempDir::new().unwrap();
        let bin = mock_tmp.path().join("bin");
        let proc_root = mock_tmp.path().join("proc");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::create_dir_all(&proc_root).unwrap();
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let ssh_log = mock_tmp.path().join("ssh.log");
        let docker_log = mock_tmp.path().join("docker.log");
        let nvidia_log = mock_tmp.path().join("nvidia.log");

        let mut tools = TeardownTools::with_mock_dir(&bin, proc_root);
        tools.ssh_bin = bin.join("ssh").to_string_lossy().into_owned();

        // Always record nvidia-smi calls (must NOT be called when dropping export-mem with gpu0 retained).
        make_mock_exec(
            &bin,
            "nvidia-smi",
            &format!("echo \"nvidia-smi $*\" >> '{}'\nexit 0", nvidia_log.display()),
        );

        // Ticket #200 holds release-build + ostrich (remote fail-closed).
        insert_held_ticket(
            &conn,
            200,
            my_pid,
            my_ticks,
            &["release-build", "ostrich"],
            Some(&["release-build", "ostrich"]),
            false,
            &[("release-build", &[0]), ("ostrich", &[0])],
        );
        let mut ostrich_slots = BTreeMap::new();
        ostrich_slots.insert("ostrich".to_string(), vec![0]);

        // 1. Plain remote fail-closed drop without --container or durable job identity MUST refuse fail-closed.
        make_mock_exec(
            &bin,
            "ssh",
            &format!("echo \"ssh $*\" >> '{}'\nexit 0", ssh_log.display()),
        );
        let ctx_plain_remote = DropTeardownContext {
            ticket_seq: 200,
            owner_pid: my_pid,
            dropped_resources: &lock_vec(&["ostrich"]),
            dropped_slots: &ostrich_slots,
            remaining_resources: &lock_vec(&["release-build"]),
            container: None,
            remote_container_hosts: &lock_vec(&["ostrich"]),
            remote_fail_closed_hosts: &lock_vec(&["ostrich"]),
            local_has_container_target: false,
            local_fail_closed: false,
            local_fail_closed_remains: false,
            local_gpu_indices: &[],
            local_non_gpu_fail_closed_locks: &[],
            cooperative_surrender: false,
            ws_id: "ws-test",
            job_identity: None,
            verify_deadline: Instant::now() + Duration::from_secs(2),
        };
        let err_plain = verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_plain_remote, &tools)
            .unwrap_err();
        assert!(
            err_plain.contains("ostrich") && err_plain.contains("unverified remote partial release"),
            "plain remote drop without container/job_identity must refuse fail-closed, got: {err_plain}"
        );
        assert!(!ssh_log.exists(), "plain unverified remote drop must refuse before calling ssh");

        // 2a. Remote fail-closed drop WITH --container invokes mock ssh; fails when running, succeeds when absent.
        let ctx_remote_ctr = DropTeardownContext {
            container: Some("seed-ctr"),
            verify_deadline: Instant::now() + Duration::from_millis(250),
            ..ctx_plain_remote.clone()
        };
        make_mock_exec(
            &bin,
            "ssh",
            &format!("echo \"ssh $*\" >> '{}'\nprintf 'true\\n'", ssh_log.display()),
        );
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_remote_ctr, &tools).is_err(),
            "running remote container must fail closed"
        );
        let slog = std::fs::read_to_string(&ssh_log).unwrap();
        assert!(slog.contains("ostrich") && slog.contains("seed-ctr"), "got: {slog}");
        make_mock_exec(
            &bin,
            "ssh",
            &format!(
                "echo \"ssh $*\" >> '{}'\ncase \"$*\" in *inspect*) printf 'false\\n' ;; *) ;; esac\nexit 0",
                ssh_log.display()
            ),
        );
        let ctx_remote_ctr_ok = DropTeardownContext {
            verify_deadline: Instant::now() + Duration::from_secs(2),
            ..ctx_remote_ctr.clone()
        };
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_remote_ctr_ok, &tools).is_ok(),
            "absent remote container must pass"
        );

        // 2b. Remote fail-closed drop WITH durable job_identity invokes mock ssh job teardown probe.
        let _ = std::fs::remove_file(&ssh_log);
        let ident = ResolvedJobIdentity {
            job_id: Some(77),
            unit_name: Some("ps-j77.service".to_string()),
            generation: None,
        };
        let ctx_remote_job = DropTeardownContext {
            container: None,
            job_identity: Some(&ident),
            verify_deadline: Instant::now() + Duration::from_secs(2),
            ..ctx_plain_remote.clone()
        };
        make_mock_exec(
            &bin,
            "ssh",
            &format!(
                "echo \"ssh $*\" >> '{}'\nprintf 'PEERSWARM_DOCKER_TEARDOWN=STILL_RUNNING ctr-77\\n'\nexit 1",
                ssh_log.display()
            ),
        );
        let err_rjob = verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_remote_job, &tools)
            .unwrap_err();
        assert!(err_rjob.contains("ostrich") && err_rjob.contains("ctr-77"), "got: {err_rjob}");
        let slog_job = std::fs::read_to_string(&ssh_log).unwrap();
        assert!(slog_job.contains("PEERSWARM_DOCKER_TEARDOWN") && slog_job.contains("77"), "got: {slog_job}");

        make_mock_exec(
            &bin,
            "ssh",
            &format!(
                "echo \"ssh $*\" >> '{}'\nprintf 'PEERSWARM_DOCKER_TEARDOWN=CLEAR\\n'\nexit 0",
                ssh_log.display()
            ),
        );
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_remote_job, &tools).is_ok(),
            "CLEAR remote job probe must succeed"
        );

        // 3. Dropping `export-mem` while local GPU `gpu0` remains held MUST NOT skip verification.
        insert_held_ticket(
            &conn,
            201,
            my_pid,
            my_ticks,
            &["gpu0", "export-mem"],
            Some(&["gpu0", "export-mem"]),
            false,
            &[("gpu0", &[0]), ("export-mem", &[0])],
        );
        let mut em_slots = BTreeMap::new();
        em_slots.insert("export-mem".to_string(), vec![0]);
        let em_locks = lock_vec(&["export-mem"]);
        let ctx_em_no_ctr = DropTeardownContext {
            ticket_seq: 201,
            owner_pid: my_pid,
            dropped_resources: &em_locks,
            dropped_slots: &em_slots,
            remaining_resources: &lock_vec(&["gpu0"]),
            container: None,
            remote_container_hosts: &[],
            remote_fail_closed_hosts: &[],
            local_has_container_target: true,
            local_fail_closed: true,
            local_fail_closed_remains: true,
            local_gpu_indices: &[],
            local_non_gpu_fail_closed_locks: &em_locks,
            cooperative_surrender: false,
            ws_id: "ws-test",
            job_identity: Some(&ident),
            verify_deadline: Instant::now() + Duration::from_secs(2),
        };
        let err_em_plain =
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_em_no_ctr, &tools).unwrap_err();
        assert!(
            err_em_plain.contains("export-mem") && err_em_plain.contains("unverified partial release"),
            "export-mem drop with gpu0 retained must refuse without --container or --surrender, got: {err_em_plain}"
        );
        assert!(!nvidia_log.exists(), "retained gpu0 must not be probed when dropping export-mem");

        // With --container: fails while running, passes when absent, never touches retained gpu0.
        make_mock_exec(
            &bin,
            "docker",
            &format!("echo \"docker $*\" >> '{}'\nprintf 'true\\n'", docker_log.display()),
        );
        let ctx_em_ctr_busy = DropTeardownContext {
            container: Some("em-ctr"),
            verify_deadline: Instant::now() + Duration::from_millis(250),
            ..ctx_em_no_ctr.clone()
        };
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_em_ctr_busy, &tools).is_err(),
            "running export-mem container must fail closed"
        );
        make_mock_exec(
            &bin,
            "docker",
            &format!(
                "echo \"docker $*\" >> '{}'\ncase \"$*\" in *inspect*) printf 'false\\n' ;; *) ;; esac\nexit 0",
                docker_log.display()
            ),
        );
        let ctx_em_ctr_ok = DropTeardownContext {
            verify_deadline: Instant::now() + Duration::from_secs(2),
            ..ctx_em_ctr_busy.clone()
        };
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_em_ctr_ok, &tools).is_ok(),
            "confirmed absent export-mem container must pass"
        );
        let dlog = std::fs::read_to_string(&docker_log).unwrap();
        assert!(dlog.contains("em-ctr"), "got: {dlog}");
        assert!(!nvidia_log.exists(), "retained gpu0 must remain untouched");

        // 4. Cooperative `--surrender`:
        // 4a. Rejects combining --surrender and --container.
        let err_combo = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 200,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: Some("seed-ctr"),
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |w, c, ctx| verify_drop_workload_teardown_with_tools(w, c, ctx, &tools),
        )
        .unwrap_err();
        assert!(err_combo.to_string().contains("--surrender cannot be combined"), "{err_combo:#}");

        // 4b. Rejects --surrender with --force-only unauthorized caller.
        let sib = LiveSibling::spawn();
        insert_held_ticket(
            &conn,
            202,
            sib.pid,
            sib.ticks,
            &["build", "dodo"],
            Some(&["build", "dodo"]),
            false,
            &[("build", &[0]), ("dodo", &[0])],
        );
        let err_force_surr = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 202,
                locks: lock_vec(&["dodo"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: true,
                verify_budget: Duration::from_secs(2),
            },
            |w, c, ctx| verify_drop_workload_teardown_with_tools(w, c, ctx, &tools),
        )
        .unwrap_err();
        assert!(err_force_surr.to_string().contains("--force alone is not permitted"), "{err_force_surr:#}");

        // 4c. Valid cooperative surrender waives missing-evidence refusal when concrete job probe is absent,
        //     but STILL executes concrete probes when job_identity exists.
        make_mock_exec(
            &bin,
            "ssh",
            "printf 'PEERSWARM_DOCKER_TEARDOWN=STILL_RUNNING ctr-77\\n'\nexit 1",
        );
        let ctx_surr_with_job = DropTeardownContext {
            cooperative_surrender: true,
            ..ctx_remote_job.clone()
        };
        assert!(
            verify_drop_workload_teardown_with_tools(&ws, &conn, &ctx_surr_with_job, &tools).is_err(),
            "cooperative surrender must NOT skip concrete durable-job remote probes"
        );

        let res_surr_remote = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 200,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |w, c, ctx| verify_drop_workload_teardown_with_tools(w, c, ctx, &tools),
        )
        .unwrap();
        assert!(res_surr_remote.surrendered);
        assert!(!res_surr_remote.teardown_checked);
        assert_eq!(res_surr_remote.remaining_locks, vec!["release-build"]);
        let ev_json: String = conn
            .query_row(
                "SELECT details_json FROM events WHERE kind = 'resource.partial_release' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let ev: serde_json::Value = serde_json::from_str(&ev_json).unwrap();
        assert_eq!(ev["cooperative_surrender"], serde_json::json!(true));
        assert_eq!(ev["teardown_checked"], serde_json::json!(false));

        let res_surr_em = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 201,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |w, c, ctx| verify_drop_workload_teardown_with_tools(w, c, ctx, &tools),
        )
        .unwrap();
        assert!(res_surr_em.surrendered);
        assert!(!res_surr_em.teardown_checked);
        assert_eq!(res_surr_em.remaining_locks, vec!["gpu0"]);
    }

    #[test]
    fn important1_exclusive_concrete_pool_member_under_partial_gate_refused() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let req_kakapo = ws.parse_resource_request(&lock_vec(&["kakapo"])).unwrap();
        let run_nest = |conn: &mut Connection, parsed: &ParsedResourceRequest, exclusive: bool| {
            let tx = conn.transaction().unwrap();
            let res = check_nesting_in_tx(&ws, &tx, parsed, exclusive, &BTreeMap::new()).unwrap();
            tx.commit().unwrap();
            res
        };
        let run_reval = |conn: &mut Connection, gate_seq: i64, exclusive: bool| {
            let tx = conn.transaction().unwrap();
            let res = revalidate_nested_backing_in_tx(
                &ws,
                &tx,
                gate_seq,
                &req_kakapo.canonical_tokens,
                exclusive,
                &lock_vec(&["kakapo"]),
                &BTreeMap::new(),
            )
            .unwrap();
            tx.commit().unwrap();
            res
        };
        let clear = |conn: &Connection| {
            conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
            conn.execute("DELETE FROM resource_allocations", []).unwrap();
            conn.execute("DELETE FROM resource_tickets", []).unwrap();
        };
        let insert_gate = |conn: &Connection,
                           seq: i64,
                           resources: &[&str],
                           allocs: &[(&str, &[i64])]| {
            let j = serde_json::to_string(resources).unwrap();
            conn.execute(
                "INSERT INTO resource_tickets
                    (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
                 VALUES (?1, ?2, ?2, 0, 1, 'held', ?3, ?4, 'agy', 'gate', '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
                params![seq, j, my_pid, my_ticks],
            )
            .unwrap();
            for (res, slots) in allocs {
                for slot in *slots {
                    conn.execute(
                        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, ?3)",
                        params![seq, res, slot],
                    )
                    .unwrap();
                }
            }
        };

        // 1. Non-exclusive gate holding 1/3 kakapo + kakapo-gpu:
        //    - `--exclusive --locks kakapo` MUST be refused in both check_nesting_in_tx and revalidate_nested_backing_in_tx.
        //    - non-exclusive `--locks kakapo` MUST still be allowed.
        insert_gate(
            &conn,
            1,
            &["kakapo", "kakapo-gpu"],
            &[("kakapo", &[0]), ("kakapo-gpu", &[0])],
        );
        assert!(
            matches!(run_nest(&mut conn, &req_kakapo, true), NestCheck::Refused(m) if m.contains("1/3") && m.contains("kakapo"))
        );
        assert!(
            matches!(run_reval(&mut conn, 1, true), NestedBackingStatus::Invalid(m) if m.contains("kakapo(1/3)"))
        );
        assert!(matches!(run_nest(&mut conn, &req_kakapo, false), NestCheck::Enclosed { gate_seq: 1, .. }));
        assert!(matches!(run_reval(&mut conn, 1, false), NestedBackingStatus::Ready(_)));

        // 2. Non-exclusive gate holding 3/3 kakapo WITHOUT kakapo-gpu: refused in both.
        clear(&conn);
        insert_gate(&conn, 1, &["kakapo"], &[("kakapo", &[0, 1, 2])]);
        assert!(
            matches!(run_nest(&mut conn, &req_kakapo, true), NestCheck::Refused(m) if m.contains("kakapo-gpu"))
        );
        assert!(
            matches!(run_reval(&mut conn, 1, true), NestedBackingStatus::Invalid(m) if m.contains("kakapo-gpu"))
        );

        // 3. Intermediate pass-through wrapper holding only `["kakapo"]` (omitting `kakapo-gpu`)
        //    atop backing holding full kakapo(0..3)+kakapo-gpu(0): refused in both.
        clear(&conn);
        insert_gate(
            &conn,
            1,
            &["kakapo", "kakapo-gpu"],
            &[("kakapo", &[0, 1, 2]), ("kakapo-gpu", &[0])],
        );
        conn.execute(
            "INSERT INTO resource_tickets
                (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
             VALUES (2, '[\"kakapo\"]', '[\"kakapo\"]', 0, 1, 'held', ?1, ?2, 'agy', 'wrap', 1, '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        assert!(
            matches!(run_nest(&mut conn, &req_kakapo, true), NestCheck::Refused(m) if m.contains("kakapo-gpu"))
        );
        assert!(
            matches!(run_reval(&mut conn, 2, true), NestedBackingStatus::Invalid(m) if m.contains("kakapo-gpu"))
        );

        // 4. Non-exclusive gate holding full kakapo(0..3)+kakapo-gpu(0): allowed cleanly.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 2", []).unwrap();
        assert!(matches!(run_nest(&mut conn, &req_kakapo, true), NestCheck::Enclosed { gate_seq: 1, .. }));
        assert!(matches!(run_reval(&mut conn, 1, true), NestedBackingStatus::Ready(_)));

        // 5. Partial companion capacity (kakapo-gpu capacity=2, held=1/2): refused in both.
        let mut toml_cap2 = ROCE_8SPARK_RELEASE_BUILD_TOML.replace(
            "kakapo-gpu = { capacity = 1, ssh_host = \"kakapo\", device_id = \"0\" }",
            "kakapo-gpu = { capacity = 2, ssh_host = \"kakapo\", device_id = \"0\" }",
        );
        if toml_cap2 == ROCE_8SPARK_RELEASE_BUILD_TOML {
            toml_cap2 = format!("{ROCE_8SPARK_RELEASE_BUILD_TOML}\n");
        }
        let (_tmp2, mut ws2, mut conn2) = setup_ws(&toml_cap2, true);
        ws2.config
            .resources
            .definitions
            .get_mut("kakapo-gpu")
            .unwrap()
            .capacity = 2;
        let req2 = ws2.parse_resource_request(&lock_vec(&["kakapo"])).unwrap();
        conn2
            .execute(
                "INSERT INTO resource_tickets
                    (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at, granted_at)
                 VALUES (1, '[\"kakapo\",\"kakapo-gpu\"]', '[\"kakapo\",\"kakapo-gpu\"]', 0, 1, 'held', ?1, ?2, 'agy', 'gate', '2026-12-31T00:00:00Z', '2026-12-31T00:00:00Z')",
                params![my_pid, my_ticks],
            )
            .unwrap();
        for (res, slot) in [("kakapo", 0), ("kakapo", 1), ("kakapo", 2), ("kakapo-gpu", 0)] {
            conn2
                .execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, ?1, ?2)",
                    params![res, slot],
                )
                .unwrap();
        }
        let tx = conn2.transaction().unwrap();
        assert!(matches!(
            check_nesting_in_tx(&ws2, &tx, &req2, true, &BTreeMap::new()).unwrap(),
            NestCheck::Refused(m) if m.contains("1/2") && m.contains("kakapo-gpu")
        ));
        assert!(matches!(
            revalidate_nested_backing_in_tx(
                &ws2, &tx, 1, &req2.canonical_tokens, true, &lock_vec(&["kakapo"]), &BTreeMap::new()
            ).unwrap(),
            NestedBackingStatus::Invalid(m) if m.contains("kakapo-gpu(1/2)")
        ));
        tx.commit().unwrap();
    }

    #[test]
    fn important2_partial_drop_no_phantom_handoff_credit_build_export_mem() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let now = 1_800_000_000.0;

        // Exact scenario: build cap=5, 4/5 held (#1 holds build+export-mem, #2..#4 hold build).
        let mut h_build_em = HashMap::new();
        h_build_em.insert("build".to_string(), vec![0]);
        h_build_em.insert("export-mem".to_string(), vec![0]);
        let build_cap = ws.resource_capacity("build");
        let mut held = vec![ResourceTicket {
            seq: 1,
            resources: lock_vec(&["build", "export-mem"]),
            granted_resources: Some(lock_vec(&["build", "export-mem"])),
            exclusive: false,
            is_gate: false,
            state: "held".to_string(),
            pid: my_pid,
            pid_start_ticks: my_ticks,
            owner: "agy".to_string(),
            command: "em".to_string(),
            max_run_secs: None,
            stop_grace_secs: 60,
            release_by_epoch: None,
            backfilled_ahead_of: None,
            enclosing_gate_seq: None,
            fenced_job_id: None,
            fence_reason: None,
            pool_prefer: Vec::new(),
            pool_allow: BTreeMap::new(),
            pool_allow_corrupt_reason: None,
            job_id: None,
            task: None,
            branch: None,
            sha: None,
            created_at: String::new(),
            granted_at: None,
            released_at: None,
            no_backfill: false,
        }];
        let mut allocs = HashMap::new();
        allocs.insert(1, h_build_em.clone());
        insert_held_ticket(
            &conn,
            1,
            my_pid,
            my_ticks,
            &["build", "export-mem"],
            Some(&["build", "export-mem"]),
            false,
            &[("build", &[0]), ("export-mem", &[0])],
        );
        for slot in 1..(build_cap - 1) {
            let seq = (slot + 1) as i64;
            let mut t = held[0].clone();
            t.seq = seq;
            t.resources = lock_vec(&["build"]);
            t.granted_resources = Some(lock_vec(&["build"]));
            held.push(t);
            let mut m = HashMap::new();
            m.insert("build".to_string(), vec![slot as i64]);
            allocs.insert(seq, m);
        }
        // Drop `export-mem` from #1 (retaining `build`) when `free(build) == 1` and `#11` has NOT
        // taken slot 4 yet -> allowed!
        let mut q10 = held[0].clone();
        q10.seq = 10;
        q10.state = "queued".to_string();
        let mut q11 = q10.clone();
        q11.seq = 11;
        q11.resources = lock_vec(&["build"]);
        q11.granted_resources = None;

        // 1. Before drop: `#1` holds `build+export-mem`, so `#876` handoff credit lets `#11`
        //    (`build`) see `reserved_slots == 0` and take the last free `build` slot (5/5 full).
        let held_alloc_refs: Vec<&HashMap<String, Vec<i64>>> = allocs.values().collect();
        assert_eq!(
            effective_reserved_slots_on_res(&ws, "build", build_cap, &[&q10], &held_alloc_refs),
            0
        );
        let (s11, _, _) = evaluate_grant_eligibility_at(
            &ws, 11, &lock_vec(&["build"]), false, false, None, false, 60,
            &HashSet::new(), &held, &[q10.clone(), q11.clone()], &allocs, now,
        )
        .expect("#876 handoff credit lets #11 take the last build slot while #1 holds build+export-mem");
        let last_build_slot = s11["build"][0];

        // Persist queued `#10` and grant `#11` into SQLite (`free(build) == 0`).
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at)
             VALUES (10, '[\"build\",\"export-mem\"]', 0, 0, 'queued', ?1, ?2, 'agy', 'em10', 60, '2027-01-01T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        insert_held_ticket(
            &conn,
            11,
            my_pid,
            my_ticks,
            &["build"],
            Some(&["build"]),
            false,
            &[("build", &[last_build_slot])],
        );
        for slot in 1..(build_cap - 1) {
            insert_held_ticket(
                &conn,
                (slot + 1) as i64,
                my_pid,
                my_ticks,
                &["build"],
                Some(&["build"]),
                false,
                &[("build", &[slot as i64])],
            );
        }

        // Because `#11` consumed `#1`'s handoff slot (`free(build) == 0`, `r_before=0`, `r_after=1`),
        // dropping `export-mem` while retaining `build` MUST be refused!
        let err = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect_err("must refuse partial drop that invalidates active #876 handoff credit");
        assert!(
            err.to_string().contains("invalidate active #876 handoff credit"),
            "unexpected error: {err:#}"
        );

        // 2. Release `#11` so `free(build) == 1`. During unlocked teardown of `export-mem`, the
        //    `resource_partial_releases` row strips `export-mem` from `#1` in `active_held_allocs`,
        //    so `#11` (`build`) CANNOT slip in and steal the last `build` slot before Phase 2 commits!
        conn.execute("DELETE FROM resource_allocations WHERE ticket_seq = 11", []).unwrap();
        conn.execute("UPDATE resource_tickets SET state = 'released' WHERE seq = 11", []).unwrap();

        let mut saw_blocked_during_teardown = false;
        let drop_res = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |ws_cb, conn_cb, _ctx| {
                let active_cb = load_active_tickets(conn_cb).unwrap();
                let held_cb: Vec<ResourceTicket> = active_cb
                    .iter()
                    .filter(|t| t.state == "held")
                    .cloned()
                    .collect();
                let queued_cb: Vec<ResourceTicket> = active_cb
                    .iter()
                    .filter(|t| t.state == "queued")
                    .cloned()
                    .collect();
                let allocs_cb = load_allocations(conn_cb).unwrap();
                let drains_cb = load_drains(conn_cb).unwrap();
                let pending_cb = load_partial_release_dropping(conn_cb).unwrap();
                let hol = compute_hol_blockers_core(
                    ws_cb, &held_cb, &queued_cb, &allocs_cb, &drains_cb, &pending_cb, now,
                );
                let b_hol = hol.get("build").expect("build HOL blocker during teardown");
                assert_eq!(b_hol.reserved_slots, 1, "export-mem pending drop must remove handoff credit");
                assert_eq!(b_hol.bypass_free_slots, 0, "no bypass slot may remain during teardown");
                let grant_11 = evaluate_grant_eligibility_core(
                    ws_cb, 11, &lock_vec(&["build"]), false, false, None, false, 60, false,
                    &HashSet::new(), &held_cb, &[q10.clone(), q11.clone()], &allocs_cb,
                    &drains_cb, &pending_cb, &[], &BTreeMap::new(), now, true,
                );
                assert!(grant_11.is_none(), "#11 must be blocked during export-mem teardown");
                saw_blocked_during_teardown = true;
                Ok(())
            },
        )
        .expect("partial drop must succeed when free(build) == 1 covers r_after == 1");
        assert!(saw_blocked_during_teardown);
        assert_eq!(drop_res.dropped_locks, vec!["export-mem"]);
        assert_eq!(drop_res.remaining_locks, vec!["build"]);

        // 3. After Phase 2 commits: `#10` immediately grants on `export-mem` + preserved slot 4!
        held[0].resources = lock_vec(&["build"]);
        held[0].granted_resources = Some(lock_vec(&["build"]));
        allocs.get_mut(&1).unwrap().remove("export-mem");
        let (granted10, _, _) = evaluate_grant_eligibility_at(
            &ws, 10, &lock_vec(&["build", "export-mem"]), false, false, None, false, 60,
            &HashSet::new(), &held, &[q10.clone(), q11.clone()], &allocs, now,
        )
        .expect("#10 must grant immediately on export-mem + preserved build slot after #1 drops export-mem");
        assert_eq!(granted10.get("export-mem"), Some(&vec![0]));
        assert_eq!(granted10.get("build"), Some(&vec![last_build_slot]));

        // 4. Bonus: multi-resource waiter `#12` (`build+gpu0`) waiting alongside `#10` with
        //    `free(build) == 1` (`r_before=1`, `r_after=2`) also refuses dropping `export-mem`!
        let (_tmp2, ws2, mut conn2) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let build_cap2 = ws2.resource_capacity("build");
        insert_held_ticket(
            &conn2,
            1,
            my_pid,
            my_ticks,
            &["build", "export-mem"],
            Some(&["build", "export-mem"]),
            false,
            &[("build", &[0]), ("export-mem", &[0])],
        );
        for slot in 1..(build_cap2 - 1) {
            insert_held_ticket(
                &conn2,
                (slot + 1) as i64,
                my_pid,
                my_ticks,
                &["build"],
                Some(&["build"]),
                false,
                &[("build", &[slot as i64])],
            );
        }
        conn2.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at)
             VALUES (10, '[\"build\",\"export-mem\"]', 0, 0, 'queued', ?1, ?2, 'agy', 'em10', 60, '2027-01-01T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        conn2.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at)
             VALUES (12, '[\"build\",\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'agy', 'g12', 60, '2027-01-01T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        let err2 = drop_ticket_locks_with_teardown(
            &ws2,
            &mut conn2,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect_err("must refuse partial drop when r_after=2 exceeds free=1 across multi-resource waiters");
        assert!(
            err2.to_string().contains("from 1 to 2 with only 1 free"),
            "unexpected error: {err2:#}"
        );
    }

    #[test]
    fn important3_live_exec_env_excludes_dropped_locks_and_pool_vars() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();

        // Parent holds gpu0, ostrich, dodo, release-build, build.
        insert_held_ticket(
            &conn,
            1,
            my_pid,
            my_ticks,
            &["gpu0", "ostrich", "dodo", "release-build", "build"],
            Some(&["gpu0", "ostrich", "dodo", "release-build", "build"]),
            false,
            &[
                ("gpu0", &[0]),
                ("ostrich", &[0]),
                ("dodo", &[0]),
                ("release-build", &[0]),
                ("build", &[0]),
            ],
        );

        let child_grant_build = GrantInfo {
            ticket_seq: 99,
            host: None,
            resources: lock_vec(&["build"]),
            granted_locks: lock_vec(&["build"]),
            locks_held: lock_vec(&["build"]),
            pool_grants: BTreeMap::new(),
            env: BTreeMap::new(),
            legacy_bare_aliases: vec![],
            slots: BTreeMap::new(),
            exclusive: false,
            is_gate: false,
            pid: my_pid,
            owner: "agy".to_string(),
            backfilled_ahead_of: None,
            release_by_epoch: None,
            granted_at: String::new(),
            borrowed: false,
            parent_fence_id: None,
            parent_host: None,
            borrowed_resources: vec![],
        };

        // Drop `gpu0` and `ostrich`; `dodo`, `release-build`, `build` remain live.
        drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["gpu0", "ostrich"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap();

        let (tokens1, env1) = compute_live_exec_env(&ws, &mut conn, 99, &child_grant_build).unwrap();
        assert!(!tokens1.iter().any(|t| t == "gpu0" || t == "ostrich"), "got: {tokens1:?}");
        assert!(
            tokens1.iter().any(|t| t == "dodo")
                && tokens1.iter().any(|t| t == "release-build")
                && tokens1.iter().any(|t| t == "build"),
            "got: {tokens1:?}"
        );
        assert_eq!(
            env1.get("PEERSWARM_SPARK_HOSTS").map(String::as_str),
            Some("dodo"),
            "dropped ostrich must disappear from PEERSWARM_SPARK_HOSTS: {env1:?}"
        );
        assert!(
            !env1.contains_key("PEERSWARM_GPU_DEVICES") && !env1.contains_key("PEERSWARM_GPU_LOCKS"),
            "dropped gpu0 must clear GPU env vars: {env1:?}"
        );

        // Drop `dodo` too; only `release-build,build` remain live and all pool env vars clear.
        drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["dodo"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap();
        let (tokens2, env2) = compute_live_exec_env(&ws, &mut conn, 99, &child_grant_build).unwrap();
        assert_eq!(tokens2, vec!["release-build", "build"]);
        assert!(env2.is_empty(), "expected no live pool env vars, got: {env2:?}");

        // Legacy bare `sparks` (expanded concrete hosts in `resources_json` per `pools_active=1`,
        // literal `"sparks"` in `granted_resources_json`): emits `"sparks"` while all 4 remain live,
        // and stops exporting `"sparks"` once 1 of 4 concrete members is dropped.
        conn.execute("DELETE FROM resource_partial_releases", []).unwrap();
        conn.execute("DELETE FROM resource_allocations", []).unwrap();
        conn.execute("DELETE FROM resource_tickets", []).unwrap();
        insert_held_ticket(
            &conn,
            10,
            my_pid,
            my_ticks,
            &["ostrich", "dodo", "emu", "kiwi", "build"],
            Some(&["sparks", "ostrich", "dodo", "emu", "kiwi", "build"]),
            false,
            &[
                ("ostrich", &[0]),
                ("dodo", &[0]),
                ("emu", &[0]),
                ("kiwi", &[0]),
                ("build", &[0]),
            ],
        );
        let (tokens_pre, env_pre) =
            compute_live_exec_env(&ws, &mut conn, 99, &child_grant_build).unwrap();
        assert!(tokens_pre.iter().any(|t| t == "sparks"), "got: {tokens_pre:?}");
        assert_eq!(
            env_pre.get("PEERSWARM_SPARK_HOSTS").map(String::as_str),
            Some("ostrich,dodo,emu,kiwi"),
            "got: {env_pre:?}"
        );
        drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 10,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .unwrap();
        let (tokens3, env3) = compute_live_exec_env(&ws, &mut conn, 99, &child_grant_build).unwrap();
        assert!(!tokens3.iter().any(|t| t == "sparks" || t == "ostrich"), "got: {tokens3:?}");
        assert_eq!(
            env3.get("PEERSWARM_SPARK_HOSTS").map(String::as_str),
            Some("kiwi,emu,dodo"),
            "got: {env3:?}"
        );
    }

    #[test]
    fn r6148_important1_fifo_prefix_saturation_younger_exclusive_waiter() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let build_cap = ws.resource_capacity("build");
        assert!(build_cap >= 2);

        // `#1` holds `build` (slot 0) + `export-mem` (slot 0); remaining `build` slots are held
        // so `free(build) == 0`. Waiter `#10` is `build+export-mem` (non-exclusive, relying on `#1`'s
        // handoff credit), and younger waiter `#12` is exclusive `build+gpu0` which saturates the
        // full-slice `effective_reserved_slots_on_res` total at `cap`.
        insert_held_ticket(
            &conn,
            1,
            my_pid,
            my_ticks,
            &["build", "export-mem"],
            Some(&["build", "export-mem"]),
            false,
            &[("build", &[0]), ("export-mem", &[0])],
        );
        for slot in 1..build_cap {
            insert_held_ticket(
                &conn,
                (slot + 1) as i64,
                my_pid,
                my_ticks,
                &["build"],
                Some(&["build"]),
                false,
                &[("build", &[slot as i64])],
            );
        }
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at)
             VALUES (10, '[\"build\",\"export-mem\"]', 0, 0, 'queued', ?1, ?2, 'agy', 'q10', 60, '2027-01-01T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at)
             VALUES (12, '[\"build\",\"gpu0\"]', 1, 0, 'queued', ?1, ?2, 'agy', 'q12-excl', 60, '2027-01-01T00:00:02Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();

        let err = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect_err("Phase 1 must refuse dropping export-mem even when younger exclusive #12 saturates total");
        assert!(
            err.to_string().contains("invalidate active #876 handoff credit")
                && err.to_string().contains("through ticket #10"),
            "unexpected error: {err:#}"
        );

        // Phase 2: remove #12 before Phase 1 (so Phase 1 passes with free(build) == 1), then
        // insert #12 (exclusive build+gpu0) and consume the last free build slot during unlocked
        // teardown so Phase 2 must catch FIFO prefix [#10] rising from 0 to 1 with free == 0.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 12", [])
            .unwrap();
        let last_holder_seq = build_cap as i64;
        conn.execute(
            "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
            params![last_holder_seq],
        )
        .unwrap();
        conn.execute(
            "UPDATE resource_tickets SET state = 'released' WHERE seq = ?1",
            params![last_holder_seq],
        )
        .unwrap();
        let err_p2 = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["export-mem"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |ws_cb, _c, _ctx| {
                let c2 = open_workspace_db(ws_cb).unwrap();
                insert_held_ticket(
                    &c2,
                    11,
                    my_pid,
                    my_ticks,
                    &["build"],
                    Some(&["build"]),
                    false,
                    &[("build", &[(build_cap - 1) as i64])],
                );
                c2.execute(
                    "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at)
                     VALUES (12, '[\"build\",\"gpu0\"]', 1, 0, 'queued', ?1, ?2, 'agy', 'q12-excl', 60, '2027-01-01T00:00:02Z')",
                    params![my_pid, my_ticks],
                )
                .unwrap();
                Ok(())
            },
        )
        .expect_err("Phase 2 must refuse dropping export-mem when younger exclusive #12 saturates total");
        assert!(
            err_p2.to_string().contains("invalidate active #876 handoff credit")
                && err_p2.to_string().contains("through ticket #10"),
            "unexpected Phase 2 error: {err_p2:#}"
        );
    }

    #[test]
    fn r6148_blocker2_released_and_pruned_passthrough_keeps_nested_borrower() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let insert_nested = |conn: &Connection, seq: i64, gate_seq: i64, resources: &[&str]| {
            let j = serde_json::to_string(resources).unwrap();
            conn.execute(
                "INSERT INTO resource_tickets
                    (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
                 VALUES (?1, ?2, ?2, 0, 0, 'held', ?3, ?4, 'agy', 'nested', ?5, '2027-01-01T00:00:00Z', '2027-01-01T00:00:00Z')",
                params![seq, j, my_pid, my_ticks, gate_seq],
            )
            .unwrap();
        };

        // A (#1) holds gpu0 + build; pass-through P (#2) borrows gpu0 under A; G (#3) holds gpu0 under P.
        insert_held_ticket(
            &conn,
            1,
            my_pid,
            my_ticks,
            &["gpu0", "build"],
            Some(&["gpu0", "build"]),
            false,
            &[("gpu0", &[0]), ("build", &[0])],
        );
        insert_nested(&conn, 2, 1, &["gpu0"]);
        insert_nested(&conn, 3, 2, &["gpu0"]);

        // Part A: normal exit of P via `release_ticket_once_inner` re-parents G (#3) to A (#1).
        release_ticket_once_inner(&mut conn, 2, None, None, None).unwrap();
        let g_parent: Option<i64> = conn
            .query_row(
                "SELECT enclosing_gate_seq FROM resource_tickets WHERE seq = 3",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(g_parent, Some(1), "releasing pass-through #2 must re-parent #3 to #1");
        let err_a = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["gpu0"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect_err("must refuse dropping gpu0 while re-parented #3 remains held");
        assert!(err_a.to_string().contains("#3") && err_a.to_string().contains("gpu0"), "{err_a:#}");

        // Part B: un-reparented released intermediate P (#2) in SQLite still blocks dropping gpu0 from A.
        conn.execute(
            "UPDATE resource_tickets SET enclosing_gate_seq = 2 WHERE seq = 3",
            [],
        )
        .unwrap();
        let err_b = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["gpu0"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect_err("must traverse released intermediate #2 and refuse dropping gpu0");
        assert!(err_b.to_string().contains("#3") && err_b.to_string().contains("gpu0"), "{err_b:#}");

        // Part C: pruned/deleted intermediate P (#2) still fails closed on gpu0.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 2", [])
            .unwrap();
        let err_c = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["gpu0"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect_err("must fail closed on gpu0 when intermediate #2 was pruned");
        assert!(err_c.to_string().contains("#3") && err_c.to_string().contains("gpu0"), "{err_c:#}");

        // Part D: disjoint `build` drop still succeeds while G (#3) borrows only `gpu0`.
        let dropped_build = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 1,
                locks: lock_vec(&["build"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |_, _, _| Ok(()),
        )
        .expect("dropping disjoint build must succeed while #3 borrows only gpu0");
        assert_eq!(dropped_build.dropped_locks, vec!["build"]);
        assert_eq!(dropped_build.remaining_locks, vec!["gpu0"]);

        // Part E: Phase 2 also catches un-reparented released intermediate + held descendant added mid-drop.
        conn.execute("DELETE FROM resource_tickets WHERE seq = 3", [])
            .unwrap();
        conn.execute("DELETE FROM resource_allocations WHERE ticket_seq = 1", [])
            .unwrap();
        conn.execute("UPDATE resource_tickets SET state = 'released' WHERE seq = 1", [])
            .unwrap();
        insert_held_ticket(
            &conn,
            10,
            my_pid,
            my_ticks,
            &["gpu0", "build"],
            Some(&["gpu0", "build"]),
            false,
            &[("gpu0", &[0]), ("build", &[0])],
        );
        let err_p2 = drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: 10,
                locks: lock_vec(&["gpu0"]),
                ready_file: None,
                container: None,
                surrender: true,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |ws_cb, _c, _ctx| {
                let c2 = open_workspace_db(ws_cb).unwrap();
                c2.execute(
                    "INSERT INTO resource_tickets
                        (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, released_at)
                     VALUES (11, '[\"gpu0\"]', '[\"gpu0\"]', 0, 0, 'released', ?1, ?2, 'agy', 'pass-through', 10, '2027-01-01T00:00:00Z', '2027-01-01T00:00:01Z')",
                    params![my_pid, my_ticks],
                )
                .unwrap();
                insert_nested(&c2, 12, 11, &["gpu0"]);
                Ok(())
            },
        )
        .expect_err("Phase 2 must catch A -> released P -> held G");
        assert!(
            err_p2.to_string().contains("#12") && err_p2.to_string().contains("gpu0"),
            "{err_p2:#}"
        );
    }

    #[test]
    fn r6148_blocker3_term_during_stalled_remote_drop_does_not_skip_verification_or_release() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let mock_tmp = tempfile::tempdir().unwrap();
        let bin = mock_tmp.path().join("bin");
        let proc_root = mock_tmp.path().join("proc");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::create_dir_all(&proc_root).unwrap();
        let ssh_log = mock_tmp.path().join("ssh.log");
        make_mock_exec(&bin, "docker", "exit 0");
        make_mock_exec(
            &bin,
            "ssh",
            &format!(
                r#"echo "ssh $*" >> '{}'
case "$*" in
  *PEERSWARM_DOCKER_TEARDOWN*)
    printf 'PEERSWARM_DOCKER_TEARDOWN=CLEAR\n'
    ;;
  *inspect*)
    printf 'false\n'
    ;;
  *)
    ;;
esac
exit 0"#,
                ssh_log.display()
            ),
        );
        let mut tools = TeardownTools::with_mock_dir(&bin, proc_root);
        tools.ssh_bin = bin.join("ssh").to_string_lossy().into_owned();

        // Part A: jobless `hold ostrich,build` gets TERM (escalated_sigkill = false) while valid
        // pending `resource_partial_releases` row for `ostrich` is active.
        let rf_a = mock_tmp.path().join("hold-a.json");
        let sig_a = Arc::new(AtomicI32::new(0));
        let sig_a_w = Arc::clone(&sig_a);
        let ws_a = ws.clone();
        let rf_a_w = rf_a.clone();
        let tools_a = tools.clone();
        let handle_a = thread::spawn(move || {
            let mut c = open_workspace_db(&ws_a).unwrap();
            hold_locks_with_teardown(
                &ws_a,
                &mut c,
                HoldOptions {
                    locks: lock_vec(&["ostrich", "build"]),
                    pool: None,
                    prefer: None,
                    pool_allow: Vec::new(),
                    fallback: Vec::new(),
                    probe_ssh: false,
                    exclusive: false,
                    wait_secs: 5,
                    wait_deadline: None,
                    max_run_secs: None,
                    stop_grace_secs: 2,
                    is_gate: false,
                    ready_file: Some(&rf_a_w),
                    container: None,
                    owner: "grok",
                    task: None,
                    branch: None,
                    sha: None,
                    wait_fenced: false,
                    allow_drained: false,
                },
                &sig_a_w,
                Duration::from_secs(2),
                Duration::from_secs(2),
                |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools_a),
            )
            .unwrap()
        });
        let dl = Instant::now() + Duration::from_secs(5);
        while !rf_a.exists() {
            assert!(Instant::now() < dl, "timed out waiting for hold-a ready file");
            thread::sleep(Duration::from_millis(10));
        }
        let grant_a: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&rf_a).unwrap()).unwrap();
        let seq_a = grant_a["ticket_seq"].as_i64().unwrap();
        conn.execute(
            "INSERT INTO resource_partial_releases
                (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (?1, 'tok-stalled-a', '[\"ostrich\"]', ?2, ?3, '2027-01-01T00:00:00Z')",
            params![seq_a, my_pid, my_ticks],
        )
        .unwrap();
        sig_a.store(libc::SIGTERM, Ordering::SeqCst);
        let rc_a = handle_a.join().unwrap();
        assert_eq!(rc_a, 128 + libc::SIGTERM);
        let (st_a, _, fence_a) = ticket_state(&conn, seq_a);
        assert_eq!(st_a, "held", "ticket must stay held while remote drop is unresolved");
        assert!(
            fence_a.as_deref().unwrap_or("").contains("unresolved partial release reservation")
                || fence_a.as_deref().unwrap_or("").contains("ostrich"),
            "unexpected fence_reason: {fence_a:?}"
        );
        assert_eq!(
            partial_release_token(&conn, seq_a).as_deref(),
            Some("tok-stalled-a"),
            "active reservation must NOT be deleted while remote stop is unresolved"
        );
        assert!(allocs_map(&conn, seq_a).contains_key("ostrich"));
        assert!(allocs_map(&conn, seq_a).contains_key("build"));
        manual_release(&mut conn, seq_a, true).unwrap();

        // Part B: `hold ostrich,build --container worker` with ticket-bound job_id gets TERM
        // (overran=false, signaled=false, escalated_sigkill=false). Mock ssh MUST be invoked (even
        // though escalated_sigkill=false), and even when ssh reports CLEAR, active reservation MUST
        // prevent deleting reservation + allocations.
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
             VALUES (555, 'stalled-drop', 'ps-j555.service', 'local', 'grok', '/tmp', '[\"ostrich\",\"build\"]', 'sleep 60', '/tmp/555.log', '/tmp/555.exit', 'running', '2027-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let rf_b = mock_tmp.path().join("hold-b.json");
        let sig_b = Arc::new(AtomicI32::new(0));
        let sig_b_w = Arc::clone(&sig_b);
        let ws_b = ws.clone();
        let rf_b_w = rf_b.clone();
        let tools_b = tools.clone();
        let handle_b = thread::spawn(move || {
            let mut c = open_workspace_db(&ws_b).unwrap();
            hold_locks_with_teardown(
                &ws_b,
                &mut c,
                HoldOptions {
                    locks: lock_vec(&["ostrich", "build"]),
                    pool: None,
                    prefer: None,
                    pool_allow: Vec::new(),
                    fallback: Vec::new(),
                    probe_ssh: false,
                    exclusive: false,
                    wait_secs: 5,
                    wait_deadline: None,
                    max_run_secs: None,
                    stop_grace_secs: 2,
                    is_gate: false,
                    ready_file: Some(&rf_b_w),
                    container: Some("worker"),
                    owner: "grok",
                    task: None,
                    branch: None,
                    sha: None,
                    wait_fenced: false,
                    allow_drained: false,
                },
                &sig_b_w,
                Duration::from_secs(2),
                Duration::from_secs(2),
                |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools_b),
            )
            .unwrap()
        });
        let dl_b = Instant::now() + Duration::from_secs(5);
        while !rf_b.exists() {
            assert!(Instant::now() < dl_b, "timed out waiting for hold-b ready file");
            thread::sleep(Duration::from_millis(10));
        }
        let grant_b: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&rf_b).unwrap()).unwrap();
        let seq_b = grant_b["ticket_seq"].as_i64().unwrap();
        conn.execute(
            "UPDATE resource_tickets SET job_id = 555 WHERE seq = ?1",
            params![seq_b],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_partial_releases
                (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
             VALUES (?1, 'tok-stalled-b', '[\"ostrich\"]', ?2, ?3, '2027-01-01T00:00:00Z')",
            params![seq_b, my_pid, my_ticks],
        )
        .unwrap();
        sig_b.store(libc::SIGTERM, Ordering::SeqCst);
        let _ = handle_b.join().unwrap();
        let slog = std::fs::read_to_string(&ssh_log).unwrap_or_default();
        assert!(
            slog.contains("ostrich") && slog.contains("PEERSWARM_DOCKER_TEARDOWN"),
            "remote verification MUST NOT be skipped when pending drop exists: {slog}"
        );
        let (st_b, _, fence_b) = ticket_state(&conn, seq_b);
        assert_eq!(st_b, "held");
        assert!(
            fence_b.as_deref().unwrap_or("").contains("unresolved partial release reservation"),
            "unexpected fence_reason: {fence_b:?}"
        );
        assert_eq!(
            partial_release_token(&conn, seq_b).as_deref(),
            Some("tok-stalled-b")
        );
        assert!(allocs_map(&conn, seq_b).contains_key("ostrich"));
        assert!(allocs_map(&conn, seq_b).contains_key("build"));

        // Part C: direct race in production `Some(&ws)` release path also preserves reservation + allocs.
        conn.execute(
            "UPDATE resource_tickets SET fenced_job_id = NULL, fence_reason = ?1 WHERE seq = ?2",
            params![TEARDOWN_IN_PROGRESS_FENCE, seq_b],
        )
        .unwrap();
        let outcome =
            release_ticket_after_confirmed_teardown_with_ws(Some(&ws), &mut conn, seq_b, my_pid)
                .unwrap();
        assert_eq!(outcome, OrdinaryReleaseOutcome::PreservedActivePartialRelease);
        assert_eq!(
            partial_release_token(&conn, seq_b).as_deref(),
            Some("tok-stalled-b")
        );
        assert!(allocs_map(&conn, seq_b).contains_key("ostrich"));
        manual_release(&mut conn, seq_b, true).unwrap();

        // Part D (Review #6153 [BLOCKER 3]): non-fail-closed remote build lock `maxq-build,build`
        // with explicit `--container worker` and an active pending drop reservation MUST verify
        // remote teardown, fence on unresolved reservation, and preserve reservation + allocations
        // on the production `Some(&ws)` release path even when mock `ssh` reports `CLEAR`.
        let maxq_toml = ROCE_8SPARK_RELEASE_BUILD_TOML
            .replace(
                "\"build\", \"export-mem\"",
                "\"maxq-build\", \"build\", \"export-mem\"",
            )
            .replace(
                "[resources.definitions.build]",
                "[resources.definitions.maxq-build]\ncapacity = 1\nssh_host = \"maxq\"\nfail_closed_teardown = false\n\n[resources.definitions.build]",
            );
        assert!(maxq_toml.contains("[resources.definitions.maxq-build]"));
        let (_tmp_m, ws_m, mut conn_m) = setup_ws(&maxq_toml, true);
        assert!(!workspace_resource_requires_fail_closed_teardown(&ws_m, "maxq-build"));
        let _ = std::fs::remove_file(&ssh_log);
        conn_m
            .execute(
                "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
                 VALUES (556, 'stalled-maxq-drop', 'ps-j556.service', 'local', 'grok', '/tmp', '[\"maxq-build\",\"build\"]', 'sleep 60', '/tmp/556.log', '/tmp/556.exit', 'running', '2027-01-01T00:00:00Z')",
                [],
            )
            .unwrap();
        let rf_m = mock_tmp.path().join("hold-maxq.json");
        let sig_m = Arc::new(AtomicI32::new(0));
        let sig_m_w = Arc::clone(&sig_m);
        let ws_m_w = ws_m.clone();
        let rf_m_w = rf_m.clone();
        let tools_m = tools.clone();
        let handle_m = thread::spawn(move || {
            let mut c = open_workspace_db(&ws_m_w).unwrap();
            hold_locks_with_teardown(
                &ws_m_w,
                &mut c,
                HoldOptions {
                    locks: lock_vec(&["maxq-build", "build"]),
                    pool: None,
                    prefer: None,
                    pool_allow: Vec::new(),
                    fallback: Vec::new(),
                    probe_ssh: false,
                    exclusive: false,
                    wait_secs: 5,
                    wait_deadline: None,
                    max_run_secs: None,
                    stop_grace_secs: 2,
                    is_gate: false,
                    ready_file: Some(&rf_m_w),
                    container: Some("worker"),
                    owner: "grok",
                    task: None,
                    branch: None,
                    sha: None,
                    wait_fenced: false,
                    allow_drained: false,
                },
                &sig_m_w,
                Duration::from_secs(2),
                Duration::from_secs(2),
                |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools_m),
            )
            .unwrap()
        });
        let dl_m = Instant::now() + Duration::from_secs(5);
        while !rf_m.exists() {
            assert!(Instant::now() < dl_m, "timed out waiting for hold-maxq ready file");
            thread::sleep(Duration::from_millis(10));
        }
        let grant_m: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&rf_m).unwrap()).unwrap();
        let seq_m = grant_m["ticket_seq"].as_i64().unwrap();
        conn_m
            .execute(
                "UPDATE resource_tickets SET job_id = 556 WHERE seq = ?1",
                params![seq_m],
            )
            .unwrap();
        conn_m
            .execute(
                "INSERT INTO resource_partial_releases
                    (ticket_seq, token, dropping_resources_json, caller_pid, caller_pid_start_ticks, started_at)
                 VALUES (?1, 'tok-stalled-maxq', '[\"maxq-build\"]', ?2, ?3, '2027-01-01T00:00:00Z')",
                params![seq_m, my_pid, my_ticks],
            )
            .unwrap();
        sig_m.store(libc::SIGTERM, Ordering::SeqCst);
        let _ = handle_m.join().unwrap();
        let slog_m = std::fs::read_to_string(&ssh_log).unwrap_or_default();
        assert!(
            slog_m.contains("maxq") && slog_m.contains("PEERSWARM_DOCKER_TEARDOWN"),
            "remote verification MUST NOT be skipped on non-fail-closed maxq-build with pending drop: {slog_m}"
        );
        let (st_m, _, fence_m) = ticket_state(&conn_m, seq_m);
        assert_eq!(st_m, "held", "maxq-build ticket must remain held while drop is unresolved");
        assert!(
            fence_m
                .as_deref()
                .unwrap_or("")
                .contains("unresolved partial release reservation"),
            "unexpected fence_reason on maxq-build: {fence_m:?}"
        );
        assert_eq!(
            partial_release_token(&conn_m, seq_m).as_deref(),
            Some("tok-stalled-maxq")
        );
        assert!(allocs_map(&conn_m, seq_m).contains_key("maxq-build"));
        assert!(allocs_map(&conn_m, seq_m).contains_key("build"));

        // Direct production `Some(&ws_m)` release call must also preserve reservation + allocs.
        conn_m
            .execute(
                "UPDATE resource_tickets SET fenced_job_id = NULL, fence_reason = ?1 WHERE seq = ?2",
                params![TEARDOWN_IN_PROGRESS_FENCE, seq_m],
            )
            .unwrap();
        let outcome_m =
            release_ticket_after_confirmed_teardown_with_ws(Some(&ws_m), &mut conn_m, seq_m, my_pid)
                .unwrap();
        assert_eq!(
            outcome_m,
            OrdinaryReleaseOutcome::PreservedActivePartialRelease
        );
        assert_eq!(
            partial_release_token(&conn_m, seq_m).as_deref(),
            Some("tok-stalled-maxq")
        );
        assert!(allocs_map(&conn_m, seq_m).contains_key("maxq-build"));
        assert!(allocs_map(&conn_m, seq_m).contains_key("build"));

        // Jobless `maxq-build,build` with active pending drop via `finalize_teardown_or_fence`
        // refuses without skipping remote verification and preserves reservation + allocs.
        let _ = std::fs::remove_file(&ssh_log);
        conn_m
            .execute(
                "UPDATE resource_tickets SET job_id = NULL, fenced_job_id = NULL, fence_reason = NULL WHERE seq = ?1",
                params![seq_m],
            )
            .unwrap();
        finalize_teardown_or_fence(
            &ws_m,
            &mut conn_m,
            TeardownSpec {
                ticket_seq: seq_m,
                owner_pid: my_pid,
                owner: "grok",
                container: Some("worker"),
                container_binding: Some(ContainerBinding {
                    resource: Some("maxq-build"),
                    ssh_host: Some("maxq"),
                }),
                escalated_sigkill: false,
                overran: false,
                signaled: true,
                verify_budget: Duration::from_secs(2),
                extra_fence_reason: None,
            },
            |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools),
        );
        let slog_jobless = std::fs::read_to_string(&ssh_log).unwrap_or_default();
        assert!(
            !slog_jobless.contains("PEERSWARM_DOCKER_TEARDOWN"),
            "jobless maxq-build pending drop must not probe with empty/unrelated job identity: {slog_jobless}"
        );
        let (st_mj, _, fence_mj) = ticket_state(&conn_m, seq_m);
        assert_eq!(st_mj, "held");
        assert!(
            fence_mj
                .as_deref()
                .unwrap_or("")
                .contains("unresolved partial release reservation")
                && fence_mj.as_deref().unwrap_or("").contains("maxq-build"),
            "unexpected jobless maxq-build fence_reason: {fence_mj:?}"
        );
        assert_eq!(
            partial_release_token(&conn_m, seq_m).as_deref(),
            Some("tok-stalled-maxq")
        );
        assert!(allocs_map(&conn_m, seq_m).contains_key("maxq-build"));
        assert!(allocs_map(&conn_m, seq_m).contains_key("build"));
        manual_release(&mut conn_m, seq_m, true).unwrap();
    }

    #[test]
    fn r6148_blocker1_container_reuse_binding_retirement_and_label_guard() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let ws_id = crate::ephemeral::workspace_id(&ws);
        let mock_tmp = tempfile::tempdir().unwrap();
        let bin = mock_tmp.path().join("bin");
        let proc_root = mock_tmp.path().join("proc");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::create_dir_all(&proc_root).unwrap();
        let docker_log = mock_tmp.path().join("docker.log");
        let docker_stop_log = mock_tmp.path().join("docker_stop.log");
        let ssh_log = mock_tmp.path().join("ssh.log");
        let ssh_stop_log = mock_tmp.path().join("ssh_stop.log");
        let b_worker_marker = mock_tmp.path().join("b_worker_running");
        let cid_a = "a".repeat(64);
        let cid_b = "b".repeat(64);
        let state_ticket = mock_tmp.path().join("worker_ticket");
        let state_ws = mock_tmp.path().join("worker_ws");
        std::fs::write(&state_ticket, "").unwrap();
        std::fs::write(&state_ws, "").unwrap();

        make_mock_exec(
            &bin,
            "docker",
            &format!(
                r#"echo "docker $*" >> '{}'
case "${{1:-}}" in
  inspect)
    target=""
    for arg in "$@"; do
      target="$arg"
    done
    if [ "$target" = "worker" ] || [ "$target" = "{cid_b}" ] || [ "$target" = "{cid_a}" ]; then
      if [ -f '{}' ]; then
        t="$(cat '{}' 2>/dev/null || true)"
        w="$(cat '{}' 2>/dev/null || true)"
        echo "{cid_b}|true|$w|$t"
      else
        echo "{cid_a}|false||"
      fi
      exit 0
    fi
    exit 1
    ;;
  ps)
    if [ -f '{}' ]; then
      echo "{cid_b}|worker"
    fi
    exit 0
    ;;
  stop)
    echo "stop $*" >> '{}'
    exit 0
    ;;
  *)
    exit 0
    ;;
esac"#,
                docker_log.display(),
                b_worker_marker.display(),
                state_ticket.display(),
                state_ws.display(),
                b_worker_marker.display(),
                docker_stop_log.display(),
            ),
        );
        make_mock_exec(
            &bin,
            "nvidia-smi",
            "case \"${1:-}\" in\n  --query-gpu=*) echo '0, GPU-00000000-0000-0000-0000-000000000000' ;;\n  --query-compute-apps=*) ;;\nesac\nexit 0",
        );
        make_mock_exec(
            &bin,
            "ssh",
            &format!(
                r#"echo "ssh $*" >> '{}'
case "$*" in
  *" stop "*)
    echo "ssh-stop $*" >> '{}'
    exit 0
    ;;
  *inspect*)
    if [ -f '{}' ]; then
      echo "{cid_b}|true||"
    else
      echo "{cid_a}|false||"
    fi
    exit 0
    ;;
  *ps*)
    if [ -f '{}' ]; then
      echo "{cid_b}|worker"
    fi
    exit 0
    ;;
  *)
    exit 0
    ;;
esac"#,
                ssh_log.display(),
                ssh_stop_log.display(),
                b_worker_marker.display(),
                b_worker_marker.display(),
            ),
        );
        let mut tools = TeardownTools::with_mock_dir(&bin, proc_root);
        tools.ssh_bin = bin.join("ssh").to_string_lossy().into_owned();
        let sib_b = LiveSibling::spawn();
        let insert_b_ticket = |conn: &Connection, res: &str| -> i64 {
            let b_seq: i64 = conn
                .query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM resource_tickets", [], |r| r.get(0))
                .unwrap();
            let arr = [res];
            insert_held_ticket(conn, b_seq, sib_b.pid, sib_b.ticks, &arr, Some(&arr), false, &[(res, &[0])]);
            b_seq
        };

        // Part A: Local GPU drop + same-name unlabeled `worker` reused by B (both hold TERM and timeout).
        for use_timeout in [false, true] {
            let _ = std::fs::remove_file(&docker_stop_log);
            let _ = std::fs::remove_file(&b_worker_marker);
            let rf = mock_tmp.path().join(format!("hold-local-{use_timeout}.json"));
            let sig = Arc::new(AtomicI32::new(0));
            let sig_w = Arc::clone(&sig);
            let ws_w = ws.clone();
            let rf_w = rf.clone();
            let tools_w = tools.clone();
            let h = thread::spawn(move || {
                let mut c = open_workspace_db(&ws_w).unwrap();
                hold_locks_with_teardown(
                    &ws_w,
                    &mut c,
                    HoldOptions {
                        locks: lock_vec(&["gpu0", "build"]),
                        pool: None,
                        prefer: None,
                        pool_allow: Vec::new(),
                        fallback: Vec::new(),
                        probe_ssh: false,
                        exclusive: false,
                        wait_secs: 5,
                        wait_deadline: None,
                        max_run_secs: if use_timeout { Some(1) } else { None },
                        stop_grace_secs: 0,
                        is_gate: false,
                        ready_file: Some(&rf_w),
                        container: Some("worker"),
                        owner: "grok",
                        task: None,
                        branch: None,
                        sha: None,
                        wait_fenced: false,
                        allow_drained: false,
                    },
                    &sig_w,
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools_w),
                )
                .unwrap()
            });
            let dl = Instant::now() + Duration::from_secs(5);
            while !rf.exists() {
                assert!(Instant::now() < dl);
                thread::sleep(Duration::from_millis(10));
            }
            let grant_a: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&rf).unwrap()).unwrap();
            let seq_a = grant_a["ticket_seq"].as_i64().unwrap();
            drop_ticket_locks_with_teardown(
                &ws,
                &mut conn,
                DropOptions {
                    seq: seq_a,
                    locks: lock_vec(&["gpu0"]),
                    ready_file: Some(&rf),
                    container: Some("worker"),
                    surrender: false,
                    force: false,
                    verify_budget: Duration::from_secs(2),
                },
                |w, cc, ctx| verify_drop_workload_teardown_with_tools(w, cc, ctx, &tools),
            )
            .unwrap();
            let seq_b = insert_b_ticket(&conn, "gpu0");
            std::fs::write(&b_worker_marker, "1").unwrap();
            if !use_timeout {
                sig.store(libc::SIGTERM, Ordering::SeqCst);
            }
            let _ = h.join().unwrap();
            assert!(
                !docker_stop_log.exists(),
                "hold finalization (timeout={use_timeout}) must NEVER stop B's reused worker"
            );
            manual_release(&mut conn, seq_a, true).unwrap();
            manual_release(&mut conn, seq_b, true).unwrap();
        }

        // Part B: Remote drop redirect (`ostrich,build` and `ostrich,dodo`) on hold TERM + timeout.
        for second in ["build", "dodo"] {
            let _ = std::fs::remove_file(&docker_stop_log);
            let _ = std::fs::remove_file(&ssh_stop_log);
            let _ = std::fs::remove_file(&b_worker_marker);
            let rf = mock_tmp.path().join(format!("hold-remote-{second}.json"));
            let sig = Arc::new(AtomicI32::new(0));
            let sig_w = Arc::clone(&sig);
            let ws_w = ws.clone();
            let rf_w = rf.clone();
            let tools_w = tools.clone();
            let second_s = second.to_string();
            let h = thread::spawn(move || {
                let mut c = open_workspace_db(&ws_w).unwrap();
                hold_locks_with_teardown(
                    &ws_w,
                    &mut c,
                    HoldOptions {
                        locks: lock_vec(&["ostrich", &second_s]),
                        pool: None,
                        prefer: None,
                        pool_allow: Vec::new(),
                        fallback: Vec::new(),
                        probe_ssh: false,
                        exclusive: false,
                        wait_secs: 5,
                        wait_deadline: None,
                        max_run_secs: None,
                        stop_grace_secs: 1,
                        is_gate: false,
                        ready_file: Some(&rf_w),
                        container: Some("worker"),
                        owner: "grok",
                        task: None,
                        branch: None,
                        sha: None,
                        wait_fenced: false,
                        allow_drained: false,
                    },
                    &sig_w,
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools_w),
                )
                .unwrap()
            });
            let dl = Instant::now() + Duration::from_secs(5);
            while !rf.exists() {
                assert!(Instant::now() < dl);
                thread::sleep(Duration::from_millis(10));
            }
            let grant_a: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&rf).unwrap()).unwrap();
            let seq_a = grant_a["ticket_seq"].as_i64().unwrap();
            drop_ticket_locks_with_teardown(
                &ws,
                &mut conn,
                DropOptions {
                    seq: seq_a,
                    locks: lock_vec(&["ostrich"]),
                    ready_file: Some(&rf),
                    container: Some("worker"),
                    surrender: false,
                    force: false,
                    verify_budget: Duration::from_secs(2),
                },
                |w, cc, ctx| verify_drop_workload_teardown_with_tools(w, cc, ctx, &tools),
            )
            .unwrap();
            let seq_b = insert_b_ticket(&conn, "ostrich");
            std::fs::write(&b_worker_marker, "1").unwrap();
            sig.store(libc::SIGTERM, Ordering::SeqCst);
            let _ = h.join().unwrap();
            assert!(
                !docker_stop_log.exists(),
                "remote drop ({second}) must NEVER redirect docker stop to local host"
            );
            assert!(
                !ssh_stop_log.exists(),
                "remote drop ({second}) must NEVER redirect ssh stop to {second} or stop B's worker on ostrich"
            );
            manual_release(&mut conn, seq_a, true).unwrap();
            manual_release(&mut conn, seq_b, true).unwrap();
        }

        // Part C: `exec` finalizer path (`finalize_teardown_or_fence`) after remote AND local GPU drop.
        let _ = std::fs::remove_file(&docker_stop_log);
        let _ = std::fs::remove_file(&ssh_stop_log);
        let _ = std::fs::remove_file(&b_worker_marker);
        let g_exec = acquire_now(&ws, &mut conn, &["ostrich", "build"], false, "grok", "exec-ctr");
        drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: g_exec.ticket_seq,
                locks: lock_vec(&["ostrich"]),
                ready_file: None,
                container: Some("worker"),
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |w, cc, ctx| verify_drop_workload_teardown_with_tools(w, cc, ctx, &tools),
        )
        .unwrap();
        std::fs::write(&b_worker_marker, "1").unwrap();
        finalize_teardown_or_fence(
            &ws,
            &mut conn,
            TeardownSpec {
                ticket_seq: g_exec.ticket_seq,
                owner_pid: g_exec.pid,
                owner: "grok",
                container: Some("worker"),
                container_binding: Some(ContainerBinding {
                    resource: Some("ostrich"),
                    ssh_host: Some("ostrich"),
                }),
                escalated_sigkill: false,
                overran: false,
                signaled: true,
                verify_budget: Duration::from_secs(2),
                extra_fence_reason: None,
            },
            |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools),
        );
        assert!(!docker_stop_log.exists(), "exec finalizer must not redirect to local host");
        assert!(!ssh_stop_log.exists(), "exec finalizer must not stop B's remote worker");
        manual_release(&mut conn, g_exec.ticket_seq, true).unwrap();

        let _ = std::fs::remove_file(&docker_stop_log);
        let _ = std::fs::remove_file(&b_worker_marker);
        let g_exec_local =
            acquire_now(&ws, &mut conn, &["gpu0", "build"], false, "grok", "exec-ctr-local");
        drop_ticket_locks_with_teardown(
            &ws,
            &mut conn,
            DropOptions {
                seq: g_exec_local.ticket_seq,
                locks: lock_vec(&["gpu0"]),
                ready_file: None,
                container: Some("worker"),
                surrender: false,
                force: false,
                verify_budget: Duration::from_secs(2),
            },
            |w, cc, ctx| verify_drop_workload_teardown_with_tools(w, cc, ctx, &tools),
        )
        .unwrap();
        let seq_b_exec = insert_b_ticket(&conn, "gpu0");
        std::fs::write(&b_worker_marker, "1").unwrap();
        finalize_teardown_or_fence(
            &ws,
            &mut conn,
            TeardownSpec {
                ticket_seq: g_exec_local.ticket_seq,
                owner_pid: g_exec_local.pid,
                owner: "grok",
                container: Some("worker"),
                container_binding: Some(ContainerBinding {
                    resource: Some("gpu0"),
                    ssh_host: None,
                }),
                escalated_sigkill: false,
                overran: false,
                signaled: true,
                verify_budget: Duration::from_secs(2),
                extra_fence_reason: None,
            },
            |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools),
        );
        assert!(
            !docker_stop_log.exists(),
            "exec finalizer must not stop B's local worker after gpu0 drop"
        );
        manual_release(&mut conn, seq_b_exec, true).unwrap();
        manual_release(&mut conn, g_exec_local.ticket_seq, true).unwrap();

        // Part D: Direct pre-stop label/ticket/workspace guard and stop-by-immutable-ID.
        let _ = std::fs::remove_file(&docker_stop_log);
        let g_own = acquire_now(&ws, &mut conn, &["gpu0"], false, "grok", "label-check");
        let own = TicketOwnership {
            conn: &conn,
            seq: g_own.ticket_seq,
            expected_pid: g_own.pid,
        };
        std::fs::write(&b_worker_marker, "1").unwrap();
        std::fs::write(&state_ticket, (g_own.ticket_seq + 999).to_string()).unwrap();
        std::fs::write(&state_ws, &ws_id).unwrap();
        let err_ticket = stop_and_confirm_container(
            "worker",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(2),
            Some(own),
            &tools,
        )
        .unwrap_err();
        assert!(err_ticket.contains("labeled for ticket"), "got: {err_ticket}");
        assert!(!docker_stop_log.exists(), "must never stop container owned by another ticket");

        std::fs::write(&state_ticket, g_own.ticket_seq.to_string()).unwrap();
        std::fs::write(&state_ws, "other-workspace").unwrap();
        let err_ws = stop_and_confirm_container(
            "worker",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_secs(2),
            Some(own),
            &tools,
        )
        .unwrap_err();
        assert!(err_ws.contains("labeled for workspace"), "got: {err_ws}");
        assert!(!docker_stop_log.exists(), "must never stop container owned by another workspace");

        std::fs::write(&state_ws, &ws_id).unwrap();
        // Matching labels: stop is issued by immutable container ID (`cid_b`), never bare `worker`.
        let _ = stop_and_confirm_container(
            "worker",
            None,
            Some(&ws_id),
            Instant::now() + Duration::from_millis(250),
            Some(own),
            &tools,
        );
        let stops = std::fs::read_to_string(&docker_stop_log).unwrap_or_default();
        assert!(stops.contains(&cid_b), "expected stop by immutable ID, got: {stops}");
        assert!(!stops.contains("worker"), "must not stop by bare name, got: {stops}");
        manual_release(&mut conn, g_own.ticket_seq, true).unwrap();

        // Part E (Review #6153 [BLOCKER 1]): Undropped nested pass-through hold (zero own
        // `resource_allocations` rows) MUST still stop `--container worker` on TERM and timeout.
        let (my_pid, my_ticks) = current_pid_and_ticks();
        let g_parent = acquire_now(&ws, &mut conn, &["gpu0", "ostrich", "build"], false, "grok", "parent-gate");
        conn.execute(
            "UPDATE resource_tickets SET is_gate = 1 WHERE seq = ?1",
            params![g_parent.ticket_seq],
        )
        .unwrap();
        for (signaled, overran, use_remote) in [
            (true, false, false),
            (false, true, false),
            (true, false, true),
        ] {
            let _ = std::fs::remove_file(&docker_stop_log);
            let _ = std::fs::remove_file(&ssh_stop_log);
            let nested_res = if use_remote { "ostrich" } else { "gpu0" };
            let nested_host = if use_remote { Some("ostrich") } else { None };
            let nested_json = serde_json::to_string(&vec![nested_res]).unwrap();
            let nested_seq: i64 = conn
                .query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM resource_tickets", [], |r| r.get(0))
                .unwrap();
            conn.execute(
                "INSERT INTO resource_tickets
                    (seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, enclosing_gate_seq, created_at, granted_at)
                 VALUES (?1, ?2, ?2, 0, 0, 'held', ?3, ?4, 'grok', 'nested-hold', ?5, '2027-01-01T00:00:00Z', '2027-01-01T00:00:00Z')",
                params![nested_seq, nested_json, my_pid, my_ticks, g_parent.ticket_seq],
            )
            .unwrap();
            assert!(
                allocs_map(&conn, nested_seq).is_empty(),
                "nested pass-through ticket must have zero own resource_allocations"
            );
            std::fs::write(&b_worker_marker, "1").unwrap();
            std::fs::write(&state_ticket, nested_seq.to_string()).unwrap();
            std::fs::write(&state_ws, &ws_id).unwrap();
            finalize_teardown_or_fence(
                &ws,
                &mut conn,
                TeardownSpec {
                    ticket_seq: nested_seq,
                    owner_pid: my_pid,
                    owner: "grok",
                    container: Some("worker"),
                    container_binding: Some(ContainerBinding {
                        resource: Some(nested_res),
                        ssh_host: nested_host,
                    }),
                    escalated_sigkill: false,
                    overran,
                    signaled,
                    verify_budget: Duration::from_millis(250),
                    extra_fence_reason: None,
                },
                |w, cc, ctx| verify_and_stop_workload_teardown_with_tools(w, cc, ctx, &tools),
            );
            if use_remote {
                let rstops = std::fs::read_to_string(&ssh_stop_log).unwrap_or_default();
                assert!(
                    rstops.contains("ostrich") && rstops.contains(&cid_b),
                    "undropped remote nested pass-through hold must stop container on TERM/timeout: {rstops}"
                );
            } else {
                let lstops = std::fs::read_to_string(&docker_stop_log).unwrap_or_default();
                assert!(
                    lstops.contains(&cid_b) && !lstops.contains("worker"),
                    "undropped local nested pass-through hold must stop container by immutable ID (signaled={signaled}, overran={overran}): {lstops}"
                );
            }
            manual_release(&mut conn, nested_seq, true).unwrap();
        }
        manual_release(&mut conn, g_parent.ticket_seq, true).unwrap();
    }

    #[test]
    fn r6148_blocker4_ticket_bound_identity_db_only() {
        let (_tmp, _ws, conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let (my_pid, my_ticks) = current_pid_and_ticks();
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
             VALUES (999, 'unrelated', 'ps-j999.service', 'local', 'grok', '/tmp', '[\"build\"]', 'sleep 60', '/tmp/999.log', '/tmp/999.exit', 'running', '2027-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        insert_held_ticket(
            &conn,
            70,
            my_pid,
            my_ticks,
            &["ostrich", "build"],
            Some(&["ostrich", "build"]),
            false,
            &[("ostrich", &[0]), ("build", &[0])],
        );
        assert!(
            resolve_ticket_bound_job_container_identity(&conn, 70).is_none(),
            "jobless ticket must have None ticket-bound identity"
        );
        conn.execute(
            "UPDATE resource_tickets SET job_id = 999 WHERE seq = 70",
            [],
        )
        .unwrap();
        let ident = resolve_ticket_bound_job_container_identity(&conn, 70)
            .expect("ticket with bound job_id must resolve DB identity");
        assert_eq!(ident.job_id, Some(999));
        assert_eq!(ident.unit_name.as_deref(), Some("ps-j999.service"));
    }

    // =========================================================================
    // PR 1b Part 1 (#1719): --prefer and --pool-allow on counted pool tickets
    // =========================================================================

    #[test]
    fn pr1b_prefer_and_pool_allow_parsing_and_validation() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let meta = TicketMeta::default();
        let dl = Instant::now() + Duration::from_secs(5);

        // Trimming + deduplication preserving first occurrence.
        assert_eq!(
            parse_pool_prefer_arg(" cassowary , kakapo , cassowary , moa ").unwrap(),
            vec!["cassowary", "kakapo", "moa"]
        );
        for bad in ["", "   ", "kakapo,", ",kakapo", "kakapo,,cassowary"] {
            assert!(
                parse_pool_prefer_arg(bad).is_err(),
                "expected --prefer '{bad}' to fail"
            );
        }

        // Strict --pool-allow syntax parsing.
        let parsed_allow = parse_pool_allow_args(&[
            "sparks= kakapo , cassowary , kakapo ".to_string(),
            "gpu=gpu1,gpu0".to_string(),
        ])
        .unwrap();
        assert_eq!(parsed_allow["sparks"], vec!["kakapo", "cassowary"]);
        assert_eq!(parsed_allow["gpu"], vec!["gpu1", "gpu0"]);
        for bad in [
            vec!["sparks"],
            vec!["=kakapo"],
            vec!["sparks="],
            vec!["sparks=kakapo,"],
            vec!["sparks=,kakapo"],
            vec!["sparks=kakapo,,cassowary"],
            vec!["sparks=a=b"],
            vec!["sparks=kakapo", "sparks=cassowary"],
        ] {
            let specs: Vec<String> = bad.into_iter().map(str::to_string).collect();
            assert!(
                parse_pool_allow_args(&specs).is_err(),
                "expected --pool-allow {specs:?} to fail"
            );
        }

        // Fail-closed request validation for --prefer (asserting exact error messages).
        let err_no_pool = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["ostrich"]),
            Some("kakapo"),
            &[],
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "prefer-no-pool",
            &meta,
            false,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_no_pool.contains("--prefer requires at least one counted pool request"),
            "unexpected err: {err_no_pool}"
        );
        let err_unknown = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("nonexistent"),
            &[],
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "prefer-unknown",
            &meta,
            false,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_unknown.contains("unknown preferred member 'nonexistent'"),
            "unexpected err: {err_unknown}"
        );
        let err_wrong_pool = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["gpu:1"]),
            Some("kakapo"),
            &[],
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "prefer-wrong-pool",
            &meta,
            false,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_wrong_pool.contains("unknown preferred member 'kakapo'")
                && err_wrong_pool.contains("[gpu]"),
            "unexpected err: {err_wrong_pool}"
        );

        // Probe G (Review #6192 [NIT 3]): --prefer naming a member outside --pool-allow fails closed.
        let err_pref_outside = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("moa"),
            &lock_vec(&["sparks=kakapo"]),
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "prefer-outside-allow",
            &meta,
            false,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_pref_outside.contains("preferred member 'moa'")
                && err_pref_outside.contains("outside --pool-allow sparks=kakapo"),
            "unexpected err: {err_pref_outside}"
        );
        // Mixed CSV --prefer where only the second entry falls outside --pool-allow also fails closed.
        let err_pref_outside_csv = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("kakapo,rhea"),
            &lock_vec(&["sparks=kakapo,cassowary"]),
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "prefer-outside-allow-csv",
            &meta,
            false,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_pref_outside_csv.contains("preferred member 'rhea'")
                && err_pref_outside_csv.contains("outside --pool-allow sparks=kakapo,cassowary"),
            "unexpected err: {err_pref_outside_csv}"
        );

        // Fail-closed request validation for --pool-allow (incl. infeasible len < k even with --wait-fenced).
        for (label, locks, allow, wait_fenced, expect_substr) in [
            ("unknown-pool", vec!["sparks:1"], vec!["bogus=kakapo"], false, "unknown pool 'bogus'"),
            ("unknown-member", vec!["sparks:1"], vec!["sparks=bogus"], false, "unknown member 'bogus'"),
            ("no-counted-pool", vec!["ostrich"], vec!["sparks=kakapo"], false, "requires a counted pool request 'sparks:<N>'"),
            ("wrong-pool", vec!["gpu:1"], vec!["sparks=kakapo"], false, "requires a counted pool request 'sparks:<N>'"),
            ("pin-excluded", vec!["ostrich", "sparks:1"], vec!["sparks=kakapo,cassowary"], false, "pinned member 'ostrich' in pool 'sparks' is excluded by --pool-allow"),
            ("len-lt-k", vec!["sparks:2"], vec!["sparks=kakapo"], false, "only allows 1"),
            ("len-lt-k-wait-fenced", vec!["sparks:2"], vec!["sparks=kakapo"], true, "only allows 1"),
            ("len-lt-pin-plus-k", vec!["kakapo", "sparks:2"], vec!["sparks=kakapo,cassowary"], true, "needs 3 (1 pinned + 2 counted)"),
        ] {
            let err = acquire_ticket_with_pool_options_deadline(
                &ws,
                &mut conn,
                &lock_vec(&locks),
                None,
                &lock_vec(&allow),
                false,
                false,
                0,
                dl,
                None,
                false,
                10,
                "grok",
                label,
                &meta,
                wait_fenced,
                false,
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains(expect_substr),
                "validation '{label}': expected '{expect_substr}' in '{err}'"
            );
        }

        // Direct worker-mode allowlist and prefer checks.
        let mut w_allow = BTreeMap::new();
        w_allow.insert("sparks".to_string(), lock_vec(&["kakapo", "cassowary"]));
        assert!(check_worker_pool_allow(&ws, &lock_vec(&["kakapo", "kakapo-gpu"]), &w_allow).is_ok());
        assert!(check_worker_pool_allow(&ws, &lock_vec(&["moa"]), &w_allow)
            .unwrap_err()
            .contains("parent lease holds member 'moa' outside --pool-allow sparks=kakapo,cassowary"));
        let mut w_bad_pool = BTreeMap::new();
        w_bad_pool.insert("bogus".to_string(), lock_vec(&["moa"]));
        assert!(check_worker_pool_allow(&ws, &lock_vec(&["moa"]), &w_bad_pool)
            .unwrap_err()
            .contains("pool 'bogus' in --pool-allow is not allocatable"));
        let mut w_bad_member = BTreeMap::new();
        w_bad_member.insert("sparks".to_string(), lock_vec(&["nope"]));
        assert!(check_worker_pool_allow(&ws, &lock_vec(&["kakapo"]), &w_bad_member)
            .unwrap_err()
            .contains("unknown member 'nope' for pool 'sparks'"));
        assert!(check_worker_pool_prefer(&ws, &lock_vec(&["kakapo"]), &w_allow).is_ok());
        assert!(check_worker_pool_prefer(&ws, &lock_vec(&["moa"]), &w_allow)
            .unwrap_err()
            .to_string()
            .contains("preferred member 'moa' is outside --pool-allow sparks=kakapo,cassowary"));

        // Legacy --pool cannot be combined with --pool-allow.
        let pool_err = hold_locks_with_teardown(
            &ws,
            &mut conn,
            HoldOptions {
                locks: Vec::new(),
                pool: Some("sparks"),
                prefer: Some("kakapo"),
                pool_allow: lock_vec(&["sparks=kakapo"]),
                fallback: Vec::new(),
                probe_ssh: false,
                exclusive: false,
                wait_secs: 0,
                wait_deadline: Some(dl),
                max_run_secs: None,
                stop_grace_secs: 1,
                is_gate: false,
                ready_file: None,
                container: None,
                owner: "grok",
                task: None,
                branch: None,
                sha: None,
                wait_fenced: false,
                allow_drained: false,
            },
            &AtomicI32::new(0),
            Duration::from_secs(1),
            Duration::from_secs(1),
            |_, _, _| Ok(()),
        )
        .unwrap_err()
        .to_string();
        assert!(
            pool_err.contains("--pool") && pool_err.contains("--pool-allow"),
            "unexpected --pool + --pool-allow error: {pool_err}"
        );
    }

    #[test]
    fn pr1b_cli_parses_exec_and_hold_prefer_and_pool_allow() {
        use clap::Parser;
        let exec_cli = crate::cli::Cli::try_parse_from([
            "peerswarm",
            "resource",
            "exec",
            "--locks",
            "gpu:1,sparks:1",
            "--prefer",
            "kakapo,cassowary",
            "--pool-allow",
            "sparks=kakapo,cassowary",
            "--pool-allow",
            "gpu=gpu1",
            "--",
            "true",
        ])
        .unwrap();
        match exec_cli.command {
            crate::cli::Commands::Resource {
                cmd: crate::cli::ResourceCmd::Exec(a),
            } => {
                assert_eq!(a.prefer.as_deref(), Some("kakapo,cassowary"));
                assert_eq!(a.pool_allow, vec!["sparks=kakapo,cassowary", "gpu=gpu1"]);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let hold_cli = crate::cli::Cli::try_parse_from([
            "peerswarm",
            "resource",
            "hold",
            "--locks",
            "sparks:1",
            "--prefer",
            "kakapo,cassowary",
            "--pool-allow",
            "sparks=kakapo,cassowary",
        ])
        .unwrap();
        match hold_cli.command {
            crate::cli::Commands::Resource {
                cmd: crate::cli::ResourceCmd::Hold(a),
            } => {
                assert_eq!(a.prefer.as_deref(), Some("kakapo,cassowary"));
                assert_eq!(a.pool_allow, vec!["sparks=kakapo,cassowary"]);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn pr1b_prefer_ordering_fallback_and_pinned_waiter_precedence() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let meta = TicketMeta::default();
        let dl = Instant::now() + Duration::from_secs(5);

        // 1. Single-host --pool --prefer remains backward compatible and supports CSV order.
        assert_eq!(
            pick_from_pool(&ws, &mut conn, "sparks", Some("kakapo"), &[], false).unwrap(),
            "kakapo"
        );
        assert_eq!(
            pick_from_pool(&ws, &mut conn, "sparks", Some("cassowary,kakapo"), &[], false).unwrap(),
            "cassowary"
        );
        let sib_k = LiveSibling::spawn();
        let sib1 = LiveSibling::spawn();
        let sib2 = LiveSibling::spawn();
        let k_build = acquire_now(&ws, &mut conn, &["kakapo"], false, "grok", "k-build-1");
        reassign_ticket_to_sibling(&conn, k_build.ticket_seq, &sib_k);
        // With 1/3 held on kakapo, counted sparks:1 --prefer kakapo,cassowary skips kakapo and picks cassowary.
        let g1 = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("kakapo,cassowary"),
            &[],
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "pref-1",
            &meta,
            false,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(g1.pool_grants["sparks"], vec!["cassowary"]);
        assert_eq!(g1.slots["cassowary"], vec![0, 1, 2]);
        assert_eq!(g1.slots["cassowary-gpu"], vec![0]);
        reassign_ticket_to_sibling(&conn, g1.ticket_seq, &sib1);

        // 2. Release k_build so kakapo is free again, then hold cassowary: next --prefer kakapo,cassowary picks kakapo.
        manual_release(&mut conn, k_build.ticket_seq, true).unwrap();
        let g2 = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("kakapo,cassowary"),
            &[],
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "pref-2",
            &meta,
            false,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(g2.pool_grants["sparks"], vec!["kakapo"]);
        assert_eq!(g2.slots["kakapo"], vec![0, 1, 2]);
        assert_eq!(g2.slots["kakapo-gpu"], vec![0]);
        reassign_ticket_to_sibling(&conn, g2.ticket_seq, &sib2);

        // 3. When both preferred hosts are busy, falls back to default pool order (moa).
        let g3 = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("kakapo,cassowary"),
            &[],
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "pref-3",
            &meta,
            false,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(g3.pool_grants["sparks"], vec!["moa"]);
        manual_release(&mut conn, g1.ticket_seq, true).unwrap();
        manual_release(&mut conn, g2.ticket_seq, true).unwrap();
        manual_release(&mut conn, g3.ticket_seq, true).unwrap();

        // 4. Older pinned-waiter anti-collision beats pref_rank (`is_pinned_by_older` stays first).
        let now = 1_800_000_000.0;
        let held = vec![make_pool_ticket(1, &["gpu0"], "held", 1, 1, None, None, None, None)];
        let mut allocs = HashMap::new();
        insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
        let older_pin = make_pool_ticket(
            2,
            &["gpu0", "kakapo"],
            "queued",
            2,
            2,
            None,
            None,
            None,
            None,
        );
        let (chosen, _, _) = evaluate_grant_eligibility_core(
            &ws,
            3,
            &lock_vec(&["sparks:1"]),
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            &held,
            &[older_pin],
            &allocs,
            &BTreeMap::new(),
            &HashMap::new(),
            &lock_vec(&["kakapo", "cassowary"]),
            &BTreeMap::new(),
            now,
            true,
        )
        .expect("sparks:1 should grant cassowary without colliding with older pin on kakapo");
        assert!(chosen.contains_key("cassowary"), "got: {chosen:?}");
        assert!(!chosen.contains_key("kakapo"), "older pin must beat pref_rank: {chosen:?}");

        // 5. Exact-size older --pool-allow sparks=kakapo (blocked on gpu0):
        //    - younger sparks:1 --prefer kakapo avoids kakapo and takes moa;
        //    - younger concrete 1/3 kakapo build slot is blocked (dual-use seed exception honors allowlist),
        //      while cassowary 1/3 build slot grants freely.
        let mut exact_allow = BTreeMap::new();
        exact_allow.insert("sparks".to_string(), lock_vec(&["kakapo"]));
        let mut older_allow = make_pool_ticket(
            4,
            &["gpu0", "sparks:1"],
            "queued",
            4,
            4,
            None,
            None,
            None,
            None,
        );
        older_allow.pool_allow = exact_allow;
        let (chosen_y, _, _) = evaluate_grant_eligibility_core(
            &ws,
            5,
            &lock_vec(&["sparks:1"]),
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            &held,
            &[older_allow.clone()],
            &allocs,
            &BTreeMap::new(),
            &HashMap::new(),
            &lock_vec(&["kakapo"]),
            &BTreeMap::new(),
            now,
            true,
        )
        .expect("younger sparks:1 --prefer kakapo should avoid older exact allowlist and take moa");
        assert!(chosen_y.contains_key("moa"), "got: {chosen_y:?}");
        assert!(!chosen_y.contains_key("kakapo"), "got: {chosen_y:?}");

        let kakapo_seed = evaluate_grant_eligibility_core(
            &ws,
            6,
            &lock_vec(&["kakapo"]),
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            &held,
            &[older_allow.clone()],
            &allocs,
            &BTreeMap::new(),
            &HashMap::new(),
            &[],
            &BTreeMap::new(),
            now,
            true,
        );
        assert!(
            kakapo_seed.is_none(),
            "1/3 kakapo build slot must not starve older sparks:1 --pool-allow sparks=kakapo"
        );
        let cassowary_seed = evaluate_grant_eligibility_core(
            &ws,
            7,
            &lock_vec(&["cassowary"]),
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            &held,
            &[older_allow],
            &allocs,
            &BTreeMap::new(),
            &HashMap::new(),
            &[],
            &BTreeMap::new(),
            now,
            true,
        );
        assert!(
            cassowary_seed.is_some(),
            "1/3 cassowary build slot must remain unaffected by older sparks:1 --pool-allow sparks=kakapo"
        );
    }

    #[test]
    fn pr1b_pool_allow_filtering_persistence_across_reopen_and_corrupt_fail_closed() {
        let (tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let meta = TicketMeta::default();
        let dl = Instant::now() + Duration::from_secs(5);
        let (my_pid, my_ticks) = current_pid_and_ticks();

        // Hold both allowed members (kakapo, cassowary) as sibling processes while moa..ostrich are completely free.
        let sib_k = LiveSibling::spawn();
        let sib_c = LiveSibling::spawn();
        let h_k = acquire_now(&ws, &mut conn, &["kakapo"], true, "grok", "hold-kakapo");
        reassign_ticket_to_sibling(&conn, h_k.ticket_seq, &sib_k);
        let h_c = acquire_now(&ws, &mut conn, &["cassowary"], true, "grok", "hold-cassowary");
        reassign_ticket_to_sibling(&conn, h_c.ticket_seq, &sib_c);

        // Enqueue a single-shot request restricted to sparks=kakapo,cassowary with --prefer cassowary,kakapo:
        // must time out (exit 75) rather than spilling onto free moa..ostrich.
        let timed_out = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["sparks:1"]),
            Some("cassowary,kakapo"),
            &lock_vec(&["sparks=kakapo,cassowary"]),
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "allow-no-spill",
            &meta,
            false,
            false,
        )
        .unwrap();
        assert_eq!(timed_out.err(), Some(EXIT_WAIT_TIMEOUT));

        // Insert a queued ticket with persisted pool_prefer_json and pool_allow_json directly
        // to simulate a queued waiter surviving a DB close/reopen cycle.
        let allow_json = r#"{"sparks":["kakapo","cassowary"]}"#;
        let prefer_json = r#"["cassowary","kakapo"]"#;
        conn.execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, stop_grace_secs, created_at, no_backfill,
                pool_prefer_json, pool_allow_json
            ) VALUES ('[\"sparks:1\"]', 0, 0, 'queued', ?1, ?2, 'grok', 'persisted-allow', 10, '2027-01-01T00:00:00Z', 0, ?3, ?4)",
            params![my_pid, my_ticks, prefer_json, allow_json],
        )
        .unwrap();
        let q_seq = conn.last_insert_rowid();

        // Drain check: when both allowed members are drained, resource_status reports INFEASIBLE
        // AND surfaces pool_prefer / pool_allow on QueueSummary.
        drain_resource(&ws, &mut conn, "kakapo", "maint", "grok").unwrap();
        drain_resource(&ws, &mut conn, "cassowary", "maint", "grok").unwrap();
        let status = resource_status(&ws, &mut conn).unwrap();
        let sparks_status = status.pools.iter().find(|p| p.name == "sparks").unwrap();
        let q_sum = sparks_status.queued.iter().find(|q| q.seq == q_seq).unwrap();
        assert_eq!(q_sum.pool_prefer, vec!["cassowary", "kakapo"]);
        assert_eq!(q_sum.pool_allow["sparks"], vec!["kakapo", "cassowary"]);
        assert!(
            q_sum
                .infeasible_reason
                .as_deref()
                .is_some_and(|r| r.contains("allowed [kakapo,cassowary]")),
            "expected allowlist infeasible reason, got: {:?}",
            q_sum.infeasible_reason
        );
        undrain_resource(&ws, &mut conn, "kakapo", "grok").unwrap();
        undrain_resource(&ws, &mut conn, "cassowary", "grok").unwrap();

        // Close and reopen DB; verify persisted columns drive eligibility re-evaluation with zero in-memory opts.
        drop(conn);
        let ws_reopened = Workspace::load_from_root(tmp.path().join("repo")).unwrap();
        let mut conn_reopened = open_workspace_db(&ws_reopened).unwrap();
        let active = load_active_tickets(&conn_reopened).unwrap();
        let loaded_q = active.iter().find(|t| t.seq == q_seq).unwrap();
        assert_eq!(loaded_q.pool_prefer, vec!["cassowary", "kakapo"]);
        assert_eq!(loaded_q.pool_allow["sparks"], vec!["kakapo", "cassowary"]);

        // Tick 1: both allowed hosts held, moa..ostrich free -> still None.
        let (grant_tick1, _) = try_grant_ticket_with_opts(
            &ws_reopened,
            &mut conn_reopened,
            q_seq,
            &lock_vec(&["sparks:1"]),
            &[],
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            None,
            &[],
            None,
        )
        .unwrap();
        assert!(
            grant_tick1.is_none(),
            "persisted pool_allow must block spilling onto free moa..ostrich"
        );

        // Release cassowary (kakapo still held), reopen again, Tick 2 grants cassowary.
        manual_release(&mut conn_reopened, h_c.ticket_seq, true).unwrap();
        drop(conn_reopened);
        let mut conn_reopened2 = open_workspace_db(&ws_reopened).unwrap();
        let (grant_tick2, _) = try_grant_ticket_with_opts(
            &ws_reopened,
            &mut conn_reopened2,
            q_seq,
            &lock_vec(&["sparks:1"]),
            &[],
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            None,
            &[],
            None,
        )
        .unwrap();
        let g = grant_tick2.expect("persisted pool_allow ticket must grant once cassowary frees");
        assert_eq!(g.pool_grants["sparks"], vec!["cassowary"]);
        assert_eq!(g.slots["cassowary"], vec![0, 1, 2]);
        assert_eq!(g.slots["cassowary-gpu"], vec![0]);

        manual_release(&mut conn_reopened2, h_k.ticket_seq, true).unwrap();
        manual_release(&mut conn_reopened2, q_seq, true).unwrap();

        // Corrupt pool_prefer_json logs and degrades to empty without breaking other loads/requests,
        // while corrupt pool_allow_json isolates only that ticket as infeasible (Review #6192 [NIT 1]).
        conn_reopened2
            .execute(
                "INSERT INTO resource_tickets (
                    resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, stop_grace_secs, created_at, no_backfill, pool_prefer_json
                ) VALUES ('[\"sparks:1\"]', 0, 0, 'queued', ?1, ?2, 'grok', 'corrupt-prefer', 10, '2027-01-01T00:00:00Z', 0, '{bad-prefer')",
                params![my_pid, my_ticks],
            )
            .unwrap();
        let bad_pref_seq = conn_reopened2.last_insert_rowid();
        conn_reopened2
            .execute(
                "INSERT INTO resource_tickets (
                    resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, stop_grace_secs, created_at, no_backfill, pool_allow_json
                ) VALUES ('[\"sparks:1\"]', 0, 0, 'queued', ?1, ?2, 'grok', 'corrupt-allow', 10, '2027-01-01T00:00:00Z', 0, '{bad-json')",
                params![my_pid, my_ticks],
            )
            .unwrap();
        let bad_allow_seq = conn_reopened2.last_insert_rowid();

        let active_with_corrupt = load_active_tickets(&conn_reopened2)
            .expect("corrupt JSON in one row must not break global ticket loads");
        let bad_pref_t = active_with_corrupt.iter().find(|t| t.seq == bad_pref_seq).unwrap();
        assert!(bad_pref_t.pool_prefer.is_empty());
        assert!(bad_pref_t.pool_allow_corrupt_reason.is_none());
        let bad_allow_t = active_with_corrupt.iter().find(|t| t.seq == bad_allow_seq).unwrap();
        assert!(
            bad_allow_t
                .pool_allow_corrupt_reason
                .as_deref()
                .is_some_and(|r| r.contains(&format!("#{bad_allow_seq}")) && r.contains("pool_allow_json")),
            "expected corrupt reason naming seq #{bad_allow_seq}, got: {:?}",
            bad_allow_t.pool_allow_corrupt_reason
        );

        let unrelated_build = acquire_ticket_with_options_deadline(
            &ws_reopened,
            &mut conn_reopened2,
            &lock_vec(&["build"]),
            false,
            false,
            0,
            Instant::now() + Duration::from_secs(5),
            None,
            false,
            10,
            "grok",
            "unrelated-build",
            &meta,
            false,
            false,
        )
        .expect("unrelated build must succeed despite corrupt row")
        .expect("unrelated build must grant");
        manual_release(&mut conn_reopened2, unrelated_build.ticket_seq, true).unwrap();

        let st_corrupt = resource_status(&ws_reopened, &mut conn_reopened2)
            .expect("resource_status must succeed despite corrupt row");
        let sparks_corrupt = st_corrupt.pools.iter().find(|p| p.name == "sparks").unwrap();
        let bad_q_sum = sparks_corrupt.queued.iter().find(|q| q.seq == bad_allow_seq).unwrap();
        assert!(
            bad_q_sum
                .infeasible_reason
                .as_deref()
                .is_some_and(|r| r.contains(&format!("#{bad_allow_seq}")) && r.contains("pool_allow_json")),
            "expected status infeasible reason naming #{bad_allow_seq}, got: {:?}",
            bad_q_sum.infeasible_reason
        );
        // Corrupt ticket reserves 0 demand and fails closed when directly granted.
        assert_eq!(sparks_corrupt.feasible_queued_demand, 1);
        let corrupt_grant_err = try_grant_ticket_with_opts(
            &ws_reopened,
            &mut conn_reopened2,
            bad_allow_seq,
            &lock_vec(&["sparks:1"]),
            &[],
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            None,
            &[],
            None,
        )
        .unwrap_err()
        .to_string();
        assert!(
            corrupt_grant_err.contains(&format!("#{bad_allow_seq}"))
                && corrupt_grant_err.contains("pool_allow_json"),
            "unexpected corrupt grant error: {corrupt_grant_err}"
        );
        // The sibling row with corrupt pool_prefer_json still grants cleanly!
        let (bad_pref_grant, _) = try_grant_ticket_with_opts(
            &ws_reopened,
            &mut conn_reopened2,
            bad_pref_seq,
            &lock_vec(&["sparks:1"]),
            &[],
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            None,
            &[],
            None,
        )
        .unwrap();
        assert!(
            bad_pref_grant.is_some(),
            "ticket with corrupt pool_prefer_json should degrade to default order and grant"
        );
        manual_release(&mut conn_reopened2, bad_pref_seq, true).unwrap();
        manual_release(&mut conn_reopened2, bad_allow_seq, true).unwrap();
    }

    #[test]
    fn pr1b_pool_allow_nested_inheritance_and_revalidation() {
        let (_tmp, ws, mut conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let meta = TicketMeta::default();
        let dl = Instant::now() + Duration::from_secs(5);
        let (my_pid, my_ticks) = current_pid_and_ticks();

        // Acquire outer canonical lease with --pool-allow sparks=kakapo,cassowary and --prefer kakapo.
        let outer = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["release-build", "export-mem", "build", "sparks:1"]),
            Some("kakapo"),
            &lock_vec(&["sparks=kakapo,cassowary"]),
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "outer-allow",
            &meta,
            false,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(outer.pool_grants["sparks"], vec!["kakapo"]);

        // Inner request whose allowlist INCLUDES kakapo passes nested inheritance.
        let inner_ok = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["release-build", "export-mem", "build", "sparks:1"]),
            None,
            &lock_vec(&["sparks=kakapo,moa"]),
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "inner-ok",
            &meta,
            false,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(inner_ok.pool_grants["sparks"], vec!["kakapo"]);
        manual_release(&mut conn, inner_ok.ticket_seq, true).unwrap();

        // Inner request whose allowlist EXCLUDES kakapo is refused with EXIT_NESTED_REFUSED (77).
        let inner_bad = acquire_ticket_with_pool_options_deadline(
            &ws,
            &mut conn,
            &lock_vec(&["release-build", "export-mem", "build", "sparks:1"]),
            None,
            &lock_vec(&["sparks=cassowary,moa"]),
            false,
            false,
            0,
            dl,
            None,
            false,
            10,
            "grok",
            "inner-bad",
            &meta,
            false,
            false,
        )
        .unwrap();
        assert_eq!(inner_bad.err(), Some(EXIT_NESTED_REFUSED));

        // Direct check_nesting_in_tx + revalidate_nested_backing_in_tx verification.
        let parsed = ws
            .parse_resource_request(&lock_vec(&["release-build", "export-mem", "build", "sparks:1"]))
            .unwrap();
        let mut bad_allow = BTreeMap::new();
        bad_allow.insert("sparks".to_string(), lock_vec(&["cassowary"]));
        let mut good_allow = BTreeMap::new();
        good_allow.insert("sparks".to_string(), lock_vec(&["kakapo", "cassowary"]));
        {
            let tx = conn.transaction().unwrap();
            assert!(matches!(
                check_nesting_in_tx(&ws, &tx, &parsed, false, &good_allow).unwrap(),
                NestCheck::Enclosed { .. }
            ));
            assert!(matches!(
                check_nesting_in_tx(&ws, &tx, &parsed, false, &bad_allow).unwrap(),
                NestCheck::Refused(_)
            ));
            let inherited = lock_vec(&["build", "export-mem", "kakapo", "kakapo-gpu", "release-build"]);
            assert!(matches!(
                revalidate_nested_backing_in_tx(
                    &ws,
                    &tx,
                    outer.ticket_seq,
                    &parsed.canonical_tokens,
                    false,
                    &inherited,
                    &good_allow,
                )
                .unwrap(),
                NestedBackingStatus::Ready(_)
            ));
            assert!(matches!(
                revalidate_nested_backing_in_tx(
                    &ws,
                    &tx,
                    outer.ticket_seq,
                    &parsed.canonical_tokens,
                    false,
                    &inherited,
                    &bad_allow,
                )
                .unwrap(),
                NestedBackingStatus::Invalid(_)
            ));
            tx.rollback().unwrap();
        }
        manual_release(&mut conn, outer.ticket_seq, true).unwrap();

        // Outer ticket whose own pool_allow disagrees with its granted member fails closed on nested requests.
        insert_held_ticket(
            &conn,
            900,
            my_pid,
            my_ticks,
            &["sparks:1"],
            Some(&["kakapo", "kakapo-gpu"]),
            false,
            &[("kakapo", &[0, 1, 2]), ("kakapo-gpu", &[0])],
        );
        conn.execute(
            "UPDATE resource_tickets SET pool_allow_json = '{\"sparks\":[\"cassowary\"]}' WHERE seq = 900",
            [],
        )
        .unwrap();
        let parsed_sparks1 = ws.parse_resource_request(&lock_vec(&["sparks:1"])).unwrap();
        let parsed_kakapo = ws.parse_resource_request(&lock_vec(&["kakapo"])).unwrap();
        {
            let tx = conn.transaction().unwrap();
            assert!(matches!(
                check_nesting_in_tx(&ws, &tx, &parsed_sparks1, false, &BTreeMap::new()).unwrap(),
                NestCheck::Refused(_)
            ));
            assert!(matches!(
                check_nesting_in_tx(&ws, &tx, &parsed_kakapo, false, &BTreeMap::new()).unwrap(),
                NestCheck::Refused(_)
            ));
            let inherited = lock_vec(&["kakapo", "kakapo-gpu"]);
            assert!(matches!(
                revalidate_nested_backing_in_tx(
                    &ws,
                    &tx,
                    900,
                    &parsed_sparks1.canonical_tokens,
                    false,
                    &inherited,
                    &BTreeMap::new(),
                )
                .unwrap(),
                NestedBackingStatus::Invalid(_)
            ));
            tx.rollback().unwrap();
        }
        manual_release(&mut conn, 900, true).unwrap();

        // Corrupt pool_allow_json on an enclosing outer ticket fails closed naming #seq.
        conn.execute(
            "INSERT INTO resource_tickets (
                seq, resources_json, granted_resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, stop_grace_secs, created_at, granted_at, no_backfill, pool_allow_json
            ) VALUES (901, '[\"sparks:1\"]', '[\"kakapo\",\"kakapo-gpu\"]', 0, 0, 'held', ?1, ?2, 'grok', 'outer-corrupt', 10, '2027-01-01T00:00:00Z', '2027-01-01T00:00:00Z', 0, '{bad')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (901, 'kakapo', 0), (901, 'kakapo', 1), (901, 'kakapo', 2), (901, 'kakapo-gpu', 0)",
            [],
        )
        .unwrap();
        {
            let tx = conn.transaction().unwrap();
            let parsed_sparks1 = ws.parse_resource_request(&lock_vec(&["sparks:1"])).unwrap();
            let parsed_kakapo = ws.parse_resource_request(&lock_vec(&["kakapo"])).unwrap();
            assert!(matches!(
                check_nesting_in_tx(&ws, &tx, &parsed_sparks1, false, &BTreeMap::new()).unwrap(),
                NestCheck::Refused(m) if m.contains("#901") && m.contains("pool_allow_json")
            ));
            assert!(matches!(
                check_nesting_in_tx(&ws, &tx, &parsed_kakapo, false, &BTreeMap::new()).unwrap(),
                NestCheck::Refused(m) if m.contains("#901") && m.contains("pool_allow_json")
            ));
            let inherited = lock_vec(&["kakapo", "kakapo-gpu"]);
            assert!(matches!(
                revalidate_nested_backing_in_tx(
                    &ws,
                    &tx,
                    901,
                    &parsed_sparks1.canonical_tokens,
                    false,
                    &inherited,
                    &BTreeMap::new(),
                )
                .unwrap(),
                NestedBackingStatus::Invalid(m) if m.contains("#901") && m.contains("pool_allow_json")
            ));
            tx.rollback().unwrap();
        }
        manual_release(&mut conn, 901, true).unwrap();
    }

    #[test]
    fn rev6192_matching_surplus_picker_deadlines_and_hol() {
        let (_tmp, ws, _conn) = setup_ws(ROCE_8SPARK_RELEASE_BUILD_TOML, true);
        let none = BTreeMap::new();
        let now = 1_800_000_000.0;
        let q = |s: i64, r: &[&str]| make_pool_ticket(s, r, "queued", s, s, None, None, None, None);
        let h = |s: i64, r: &[&str], rel: Option<f64>| {
            make_pool_ticket(s, r, "held", s, s, None, rel, None, None)
        };
        let with_allow = |mut t: ResourceTicket, pool: &str, ms: &[&str]| {
            t.pool_allow.insert(pool.to_string(), lock_vec(ms));
            t
        };
        let eval = |seq: i64,
                    locks: &[&str],
                    max_run: Option<u64>,
                    held: &[ResourceTicket],
                    queued: &[ResourceTicket],
                    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>,
                    prefer: &[&str],
                    allow: &BTreeMap<String, Vec<String>>,
                    at: f64| {
            evaluate_grant_eligibility_core(
                &ws,
                seq,
                &lock_vec(locks),
                false,
                false,
                max_run,
                false,
                10,
                false,
                &HashSet::new(),
                held,
                queued,
                allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                &lock_vec(prefer),
                allow,
                at,
                true,
            )
            .map(|(c, b, _)| {
                let mut keys: Vec<String> = c.keys().cloned().collect();
                keys.sort();
                (keys, b)
            })
        };

        // Probe A [BLOCKER]: busy allowed member (kakapo held 3/3 without end) does NOT stall
        // unrelated sparks/gpu/build requests behind sparks:1 --pool-allow sparks=kakapo.
        let held_a = vec![h(1, &["kakapo", "kakapo-gpu"], None)];
        let mut al_a = HashMap::new();
        insert_alloc(&mut al_a, 1, "kakapo", vec![0, 1, 2]);
        insert_alloc(&mut al_a, 1, "kakapo-gpu", vec![0]);
        let o_a = vec![with_allow(q(2, &["sparks:1"]), "sparks", &["kakapo"])];
        assert!(eval(2, &["sparks:1"], None, &held_a, &o_a, &al_a, &[], &o_a[0].pool_allow, now).is_none());
        for k in [
            &["sparks:1"][..],
            &["gpu:1", "sparks:4"],
            &["moa"],
            &["cassowary"],
            &["gpu:1"],
        ] {
            for mr in [None, Some(600)] {
                let res = eval(3, k, mr, &held_a, &o_a, &al_a, &[], &none, now)
                    .unwrap_or_else(|| panic!("Probe A: younger {k:?} max_run={mr:?} must grant"));
                assert!(!res.0.iter().any(|r| r == "kakapo"), "must not touch busy kakapo: {res:?}");
            }
        }

        // Probe A2 [BLOCKER]: gpu0 held, older gpu:1 allow gpu0 -> younger gpu:1 gets gpu1.
        let held_a2 = vec![h(1, &["gpu0"], None)];
        let mut al_a2 = HashMap::new();
        insert_alloc(&mut al_a2, 1, "gpu0", vec![0]);
        let o_a2 = vec![with_allow(q(2, &["gpu:1"]), "gpu", &["gpu0"])];
        let g_a2 = eval(3, &["gpu:1"], None, &held_a2, &o_a2, &al_a2, &[], &none, now)
            .expect("Probe A2: younger gpu:1 must grant idle gpu1");
        assert_eq!(g_a2.0, vec!["gpu1"]);
        assert_eq!(g_a2.1, None);

        // Probe B [IMPORTANT 1]: picker tries alternatives to preserve older matching.
        let held_b = vec![h(1, &["gpu0", "rhea"], None)];
        let mut al_b = HashMap::new();
        insert_alloc(&mut al_b, 1, "gpu0", vec![0]);
        insert_alloc(&mut al_b, 1, "rhea", vec![0]);
        let o_b = vec![with_allow(q(2, &["gpu0", "sparks:1"]), "sparks", &["moa", "rhea"])];
        let g_b = eval(3, &["sparks:1"], None, &held_b, &o_b, &al_b, &[], &none, now)
            .expect("Probe B: younger sparks:1 must avoid moa and grant another host");
        assert!(
            !g_b.0.iter().any(|r| r == "moa" || r == "rhea"),
            "Probe B must preserve moa for older waiter, got: {g_b:?}"
        );
        let g_b_pref = eval(3, &["sparks:1"], None, &held_b, &o_b, &al_b, &["kiwi"], &none, now)
            .expect("Probe B with --prefer kiwi must grant kiwi");
        assert_eq!(g_b_pref.0, vec!["kiwi"]);

        // Probe C [IMPORTANT 2]: overlapping allowlists checked jointly.
        let held_c = vec![h(1, &["gpu0"], None), h(2, &["gpu1"], None)];
        let mut al_c = HashMap::new();
        insert_alloc(&mut al_c, 1, "gpu0", vec![0]);
        insert_alloc(&mut al_c, 2, "gpu1", vec![0]);
        let o1 = with_allow(q(3, &["gpu0", "sparks:1"]), "sparks", &["kakapo", "cassowary"]);
        let o2 = with_allow(q(4, &["gpu1", "sparks:1"]), "sparks", &["kakapo", "cassowary"]);
        let g_c_unrestricted = eval(
            5,
            &["sparks:1"],
            None,
            &held_c,
            &[o1.clone(), o2.clone()],
            &al_c,
            &["kakapo"],
            &none,
            now,
        )
        .expect("Probe C: unrestricted younger --prefer kakapo must avoid {kakapo,cassowary} and grant another host");
        assert!(
            !g_c_unrestricted
                .0
                .iter()
                .any(|r| r == "kakapo" || r == "cassowary"),
            "Probe C must leave both kakapo and cassowary for O1+O2, got: {g_c_unrestricted:?}"
        );
        // Restricted younger targeting the same {kakapo,cassowary} without max_run must be refused.
        let mut allow_kc = BTreeMap::new();
        allow_kc.insert("sparks".to_string(), lock_vec(&["kakapo", "cassowary"]));
        assert!(
            eval(
                5,
                &["sparks:1"],
                None,
                &held_c,
                &[o1.clone(), o2.clone()],
                &al_c,
                &["kakapo"],
                &allow_kc,
                now,
            )
            .is_none(),
            "Probe C: younger restricted to {{kakapo,cassowary}} cannot steal from O1+O2"
        );
        // Once GPUs free while younger holds its chosen non-overlapping host, BOTH O1 and O2 grant!
        let picked_host = g_c_unrestricted.0[0].clone();
        let held_c2 = vec![h(5, &["sparks:1"], None)];
        let mut al_c2 = HashMap::new();
        insert_alloc(&mut al_c2, 5, &picked_host, vec![0]);
        let g_o1 = eval(3, &["gpu0", "sparks:1"], None, &held_c2, &[o1.clone(), o2.clone()], &al_c2, &[], &o1.pool_allow, now)
            .expect("Probe C: O1 must grant immediately once gpu0 frees");
        let mut held_c3 = held_c2;
        held_c3.push(h(3, &["gpu0", "sparks:1"], None));
        for k in &g_o1.0 {
            let cap = ws.resource_capacity(k);
            insert_alloc(&mut al_c2, 3, k, (0..cap as i64).collect());
        }
        let g_o2 = eval(4, &["gpu1", "sparks:1"], None, &held_c3, &[o2.clone()], &al_c2, &[], &o2.pool_allow, now)
            .expect("Probe C: O2 must grant immediately after O1");
        assert!(
            g_o2.0.iter().any(|r| r == "kakapo" || r == "cassowary"),
            "unexpected O2 grant: {g_o2:?}"
        );

        // Probe D [IMPORTANT 3]: deadline agrees with grant + partly-used kakapo protection.
        let held_d = vec![
            h(1, &["export-mem"], Some(now + 36000.0)),
            h(2, &["kakapo"], Some(now + 3600.0)),
        ];
        let mut al_d = HashMap::new();
        insert_alloc(&mut al_d, 1, "export-mem", vec![0]);
        insert_alloc(&mut al_d, 2, "kakapo", vec![0]);
        let mut a_d = q(3, &["export-mem", "sparks:1"]);
        a_d.max_run_secs = Some(3600);
        let b_d = with_allow(q(4, &["sparks:1"]), "sparks", &["kakapo"]);
        let qs_d = vec![a_d.clone(), b_d.clone()];
        let w_d = compute_blocking_deadlines_core(
            &ws,
            &held_d,
            &qs_d,
            &al_d,
            &BTreeMap::new(),
            &HashMap::new(),
            99,
            now,
        );
        assert_eq!(w_d[&3], Some(now + 36000.0));
        assert_eq!(w_d[&4], Some(now + 3600.0));
        // Younger 1/3 kakapo with 5h max_run exceeds W(B)=1h -> refused (partly-used kakapo counts in before!).
        assert!(
            eval(5, &["kakapo"], Some(18000), &held_d, &qs_d, &al_d, &[], &none, now).is_none(),
            "Probe D: 5h 1/3 kakapo must not jump ahead of W(B)=1h"
        );
        // Younger 1/3 kakapo with 30m max_run fits inside W(B)=1h (and W(A)=10h) -> backfills!
        // Unrestricted #3 (a_d) fits inside the 6 dedicated cap=1 Sparks per the per-waiter rule,
        // so only allowlisted #4 (b_d) contends on kakapo -> contending_older[0] is #4.
        let bf_d = eval(5, &["kakapo"], Some(1800), &held_d, &qs_d, &al_d, &[], &none, now)
            .expect("Probe D: 30m 1/3 kakapo must backfill before W(B)=1h");
        assert_eq!(bf_d.1, Some(4));
        // When kakapo frees at 1h, B grants immediately.
        let mut al_d_1h = al_d.clone();
        al_d_1h.remove(&2);
        let g_b_1h = eval(4, &["sparks:1"], None, &held_d[..1], &qs_d, &al_d_1h, &[], &b_d.pool_allow, now + 3600.0)
            .expect("Probe D: B must grant at 1h");
        assert_eq!(g_b_1h.0, vec!["kakapo", "kakapo-gpu"]);

        // Deadline variant D2: when A is ALSO restricted to kakapo, B waits for A's finish (10.5h),
        // so a 5h 1/3 kakapo backfills cleanly.
        let a_d2 = with_allow(a_d, "sparks", &["kakapo"]);
        let qs_d2 = vec![a_d2, b_d.clone()];
        let w_d2 = compute_blocking_deadlines_core(
            &ws,
            &held_d,
            &qs_d2,
            &al_d,
            &BTreeMap::new(),
            &HashMap::new(),
            99,
            now,
        );
        assert_eq!(w_d2[&4], Some(now + 37800.0));
        assert!(eval(5, &["kakapo"], Some(18000), &held_d, &qs_d2, &al_d, &[], &none, now).is_some());

        // Deadline variant D3: A restricted to kakapo (unbounded behind 10h export-mem),
        // B restricted to {kakapo, cassowary}, kakapo free now, cassowary free at 1h -> W(B) = 1h.
        let held_d3 = vec![
            h(1, &["export-mem"], Some(now + 36000.0)),
            h(2, &["cassowary"], Some(now + 3600.0)),
        ];
        let mut al_d3 = HashMap::new();
        insert_alloc(&mut al_d3, 1, "export-mem", vec![0]);
        insert_alloc(&mut al_d3, 2, "cassowary", vec![0]);
        let a_d3 = with_allow(q(3, &["export-mem", "sparks:1"]), "sparks", &["kakapo"]);
        let b_d3 = with_allow(q(4, &["sparks:1"]), "sparks", &["kakapo", "cassowary"]);
        let w_d3 = compute_blocking_deadlines_core(
            &ws,
            &held_d3,
            &[a_d3.clone(), b_d3],
            &al_d3,
            &BTreeMap::new(),
            &HashMap::new(),
            99,
            now,
        );
        assert_eq!(w_d3[&4], Some(now + 3600.0));

        // Deadline variant D4: A restricted to busy kakapo (10h), B unrestricted with 7 free hosts -> W(B) = None.
        let held_d4 = vec![
            h(1, &["export-mem"], Some(now + 36000.0)),
            h(2, &["kakapo", "kakapo-gpu"], Some(now + 36000.0)),
        ];
        let mut al_d4 = HashMap::new();
        insert_alloc(&mut al_d4, 1, "export-mem", vec![0]);
        insert_alloc(&mut al_d4, 2, "kakapo", vec![0, 1, 2]);
        insert_alloc(&mut al_d4, 2, "kakapo-gpu", vec![0]);
        let w_d4 = compute_blocking_deadlines_core(
            &ws,
            &held_d4,
            &[a_d3, q(4, &["sparks:1"])],
            &al_d4,
            &BTreeMap::new(),
            &HashMap::new(),
            99,
            now,
        );
        assert_eq!(w_d4[&4], None);

        // Probe E [NIT 2]: HOL blocker info respects head's pool_allow (and head's own pins).
        let qs_e = vec![
            with_allow(q(2, &["export-mem", "sparks:1"]), "sparks", &["kakapo"]),
            q(3, &["export-mem"]),
        ];
        let hol_e = compute_hol_blockers(&ws, &held_a, &qs_e, &al_a, now);
        assert_eq!(
            hol_e.get("export-mem").map(|x| x.waiting_on.clone()),
            Some(vec!["sparks:1".to_string()])
        );
        assert!(eval(3, &["export-mem"], None, &held_a, &qs_e, &al_a, &[], &none, now).is_none());
        // Head pinning kakapo with allow={kakapo,moa} while moa is held must still report waiting_on sparks:1.
        let mut al_e2 = HashMap::new();
        insert_alloc(&mut al_e2, 1, "moa", vec![0]);
        let held_e2 = vec![h(1, &["moa"], None)];
        let qs_e2 = vec![
            with_allow(q(2, &["export-mem", "kakapo", "sparks:1"]), "sparks", &["kakapo", "moa"]),
            q(3, &["export-mem"]),
        ];
        let hol_e2 = compute_hol_blockers(&ws, &held_e2, &qs_e2, &al_e2, now);
        assert_eq!(
            hol_e2.get("export-mem").map(|x| x.waiting_on.clone()),
            Some(vec!["sparks:1".to_string()])
        );

        // Mixed restricted + unrestricted augmenting-path matching & multi-member backtracking picker:
        // Hold everything except {moa, rhea, kiwi}. Older: O1 allow {moa, rhea}, O2 allow {moa}, O3 unrestricted.
        let held_m = vec![h(
            1,
            &["ostrich", "dodo", "emu", "kakapo", "kakapo-gpu", "cassowary", "cassowary-gpu"],
            None,
        )];
        let mut al_m = HashMap::new();
        for host in ["ostrich", "dodo", "emu", "kakapo-gpu", "cassowary-gpu"] {
            insert_alloc(&mut al_m, 1, host, vec![0]);
        }
        insert_alloc(&mut al_m, 1, "kakapo", vec![0, 1, 2]);
        insert_alloc(&mut al_m, 1, "cassowary", vec![0, 1, 2]);
        let o_m = vec![
            with_allow(q(2, &["sparks:1"]), "sparks", &["moa", "rhea"]),
            with_allow(q(3, &["sparks:1"]), "sparks", &["moa"]),
            q(4, &["sparks:1"]),
        ];
        assert!(
            eval(5, &["sparks:1"], None, &held_m, &o_m, &al_m, &[], &none, now).is_none(),
            "mixed restricted+unrestricted waiters saturate {{moa,rhea,kiwi}} via augmenting path"
        );
        // Free ostrich too: picker must skip moa and rhea and pick kiwi or ostrich.
        let mut al_m2 = al_m.clone();
        al_m2.remove(&1);
        for host in ["dodo", "emu", "kakapo-gpu", "cassowary-gpu"] {
            insert_alloc(&mut al_m2, 1, host, vec![0]);
        }
        insert_alloc(&mut al_m2, 1, "kakapo", vec![0, 1, 2]);
        insert_alloc(&mut al_m2, 1, "cassowary", vec![0, 1, 2]);
        let g_m2 = eval(5, &["sparks:1"], None, &held_m, &o_m, &al_m2, &[], &none, now)
            .expect("with 4 free hosts, younger sparks:1 must grant without dropping M=3");
        assert!(
            !g_m2.0.iter().any(|r| r == "moa" || r == "rhea"),
            "must leave moa and rhea for restricted older waiters, got: {g_m2:?}"
        );

        // Multi-member backtracking picker: free {moa, rhea, kiwi}, older allows {moa, rhea},
        // younger requests sparks:2 -> must pick {moa, kiwi} (or {rhea, kiwi}), NOT {moa, rhea}.
        let mut al_bt = HashMap::new();
        insert_alloc(&mut al_bt, 1, "gpu0", vec![0]);
        for host in ["ostrich", "dodo", "emu", "kakapo-gpu", "cassowary-gpu"] {
            insert_alloc(&mut al_bt, 1, host, vec![0]);
        }
        insert_alloc(&mut al_bt, 1, "kakapo", vec![0, 1, 2]);
        insert_alloc(&mut al_bt, 1, "cassowary", vec![0, 1, 2]);
        let held_bt = vec![h(1, &["gpu0"], None)];
        let o_bt = vec![with_allow(q(2, &["gpu0", "sparks:1"]), "sparks", &["moa", "rhea"])];
        let g_bt = eval(3, &["sparks:2"], None, &held_bt, &o_bt, &al_bt, &[], &none, now)
            .expect("backtracking picker must pick {moa,kiwi} leaving rhea for older waiter");
        assert!(
            g_bt.0.contains(&"kiwi".to_string()) && g_bt.0.len() == 2,
            "expected kiwi plus one of moa/rhea, got: {g_bt:?}"
        );

        // Dual-use overlapping allowlists (claude G extended via M):
        // O1 allows {kakapo, rhea}, O2 allows {rhea}: jointly they need kakapo + rhea,
        // so 1/3 kakapo is blocked while 1/3 cassowary grants freely.
        let held_du = vec![h(1, &["gpu0"], None), h(2, &["gpu1"], None)];
        let mut al_du = HashMap::new();
        insert_alloc(&mut al_du, 1, "gpu0", vec![0]);
        insert_alloc(&mut al_du, 2, "gpu1", vec![0]);
        let o_du = vec![
            with_allow(q(3, &["gpu0", "sparks:1"]), "sparks", &["kakapo", "rhea"]),
            with_allow(q(4, &["gpu1", "sparks:1"]), "sparks", &["rhea"]),
        ];
        assert!(
            eval(5, &["kakapo"], None, &held_du, &o_du, &al_du, &[], &none, now).is_none(),
            "1/3 kakapo must be blocked when O1+O2 jointly need kakapo + rhea"
        );
        assert!(
            eval(5, &["cassowary"], None, &held_du, &o_du, &al_du, &[], &none, now).is_some(),
            "1/3 cassowary must grant freely"
        );

        // Partly-used member with unbounded holder: 1/3 cassowary held without end, all other
        // sparks held 3/3 without end -> younger 1/3 cassowary must NOT steal from an older
        // unrestricted waiter whose demand requires a dual-use seed node (sparks:7; unrestricted
        // sparks:1 is exempted by claude G because the 6 dedicated cap=1 Sparks cover it).
        let held_pu = vec![h(1, &["cassowary"], None), h(2, &["moa"], None)];
        let mut al_pu = HashMap::new();
        insert_alloc(&mut al_pu, 1, "cassowary", vec![0]);
        for host in ["moa", "rhea", "ostrich", "dodo", "emu", "kiwi", "kakapo-gpu"] {
            insert_alloc(&mut al_pu, 2, host, vec![0]);
        }
        insert_alloc(&mut al_pu, 2, "kakapo", vec![0, 1, 2]);
        let o_pu = vec![q(3, &["sparks:7"])];
        assert!(
            eval(4, &["cassowary"], None, &held_pu, &o_pu, &al_pu, &[], &none, now).is_none(),
            "younger 1/3 cassowary must not keep partly-used cassowary busy behind waiting sparks:7"
        );
    }

    #[test]
    fn test_review_6203_fixes() {
        const PRESSURE_TOML: &str = r#"
[project]
name = "rv6203"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu0", "gpu1", "ostrich", "dodo", "emu", "kiwi", "rhea", "moa", "kakapo", "cassowary", "kakapo-gpu", "cassowary-gpu", "maxq-build", "build", "export-mem"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions]
gpu0 = { capacity = 1, device_id = "0", fail_closed_teardown = true }
gpu1 = { capacity = 1, device_id = "1", fail_closed_teardown = true }
ostrich = { capacity = 1, ssh_host = "ostrich", fail_closed_teardown = true }
dodo = { capacity = 1, ssh_host = "dodo", fail_closed_teardown = true }
emu = { capacity = 1, ssh_host = "emu", fail_closed_teardown = true }
kiwi = { capacity = 1, ssh_host = "kiwi", fail_closed_teardown = true }
rhea = { capacity = 1, ssh_host = "rhea", fail_closed_teardown = true }
moa = { capacity = 1, ssh_host = "moa", fail_closed_teardown = true }
kakapo = { capacity = 3, ssh_host = "kakapo" }
cassowary = { capacity = 3, ssh_host = "cassowary" }
kakapo-gpu = { capacity = 1, ssh_host = "kakapo", fail_closed_teardown = true }
cassowary-gpu = { capacity = 1, ssh_host = "cassowary", fail_closed_teardown = true }
maxq-build = { capacity = 2, ssh_host = "maxq", pressure_check = true }
build = { capacity = 5 }
export-mem = { capacity = 1 }

[resources.pools.gpu]
allocatable = true
members = ["gpu0", "gpu1"]
export_env = "PEERSWARM_GPU_DEVICES"
export_locks_env = "PEERSWARM_GPU_LOCKS"

[resources.pools.sparks]
allocatable = true
members = ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich", "kakapo", "cassowary"]
export_env = "PEERSWARM_SPARK_HOSTS"
exclusive_members = true
member_companions = { kakapo = ["kakapo-gpu"], cassowary = ["cassowary-gpu"] }
legacy_bare_members = ["ostrich", "dodo", "emu", "kiwi"]
"#;
        let (_tmp, ws, mut conn) = setup_ws(PRESSURE_TOML, true);
        let now = 1_800_000_000.0;
        let h = 3600.0;
        let iso = |t: f64| {
            chrono::DateTime::<chrono::Utc>::from_timestamp(t as i64, 0)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        let q = |s: i64, r: &[&str], mr: Option<i64>| {
            let mut t = make_pool_ticket(s, r, "queued", s, s, mr, None, None, None);
            t.stop_grace_secs = 10;
            t.created_at = iso(now - 60.0);
            t
        };
        let held_t = |s: i64, r: &[&str], rel: Option<f64>| {
            let mut t = make_pool_ticket(s, r, "held", s, s, rel.map(|x| x as i64), rel.map(|x| now + x), None, None);
            t.stop_grace_secs = 10;
            t
        };
        let with_allow = |mut t: ResourceTicket, pool: &str, ms: &[&str]| {
            t.pool_allow.insert(pool.to_string(), lock_vec(ms));
            t
        };
        let eval = |t: &ResourceTicket,
                    held: &[ResourceTicket],
                    queued: &[ResourceTicket],
                    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>| {
            evaluate_grant_eligibility_core(
                &ws,
                t.seq,
                &t.resources,
                t.exclusive,
                t.is_gate,
                t.max_run_secs.map(|x| x as u64),
                t.no_backfill,
                t.stop_grace_secs as u64,
                false,
                &HashSet::new(),
                held,
                queued,
                allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                &t.pool_prefer,
                &t.pool_allow,
                now,
                true,
            )
            .map(|(c, b, _)| (c.into_keys().collect::<Vec<_>>(), b))
        };

        // 1a. Blocker repro 1 (card): older #10 gpu:1,sparks:7 + older #11 gpu0,export-mem must
        // block younger #12 gpu0 --max-run 32400 (which would delay #10 from 15 min to ~9 h).
        let mut al1 = HashMap::new();
        insert_alloc(&mut al1, 1, "gpu1", vec![0]);
        insert_alloc(&mut al1, 2, "export-mem", vec![0]);
        insert_alloc(&mut al1, 3, "moa", vec![0]);
        insert_alloc(&mut al1, 3, "rhea", vec![0]);
        let held1 = vec![
            held_t(1, &["gpu1"], Some(20.0 * h)),
            held_t(2, &["export-mem"], Some(10.0 * h)),
            held_t(3, &["moa", "rhea"], Some(900.0)),
        ];
        let o1 = q(10, &["gpu:1", "sparks:7"], Some(3600));
        let o2 = q(11, &["gpu0", "export-mem"], None);
        let k_long = q(12, &["gpu0"], Some(32400));
        let k_short = q(12, &["gpu0"], Some(600));
        let q_long = vec![o1.clone(), o2.clone(), k_long.clone()];
        let q_short = vec![o1.clone(), o2.clone(), k_short.clone()];
        assert!(
            eval(&k_long, &held1, &q_long, &al1).is_none(),
            "blocker repro 1: gpu0 --max-run 32400 must be refused behind gpu:1,sparks:7 + gpu0,export-mem"
        );
        assert!(
            eval(&k_short, &held1, &q_short, &al1).is_some(),
            "blocker repro 1: gpu0 --max-run 600 fits before 15-min #10 deadline"
        );
        let w1 = compute_blocking_deadlines_core(
            &ws,
            &held1,
            &q_long,
            &al1,
            &BTreeMap::new(),
            &HashMap::new(),
            99,
            now,
        );
        // #10 starts at now + 900.0 with finish capped at 900.0 + LOOKAHEAD_SECS (1800.0) = 2700.0;
        // #12 waits for #10 to finish (not 0.0, because touched soft-pin gpu0 stays in avail_before).
        assert_eq!(w1[&12], Some(now + 2700.0));
        // Direct check of pool_surplus_ok_at_time when touched_t intersects a soft-pin member.
        let elig_gpu = vec!["gpu0".to_string(), "gpu1".to_string()];
        let o1_pins = BTreeSet::new();
        let o2_pins = BTreeSet::from(["gpu0".to_string()]);
        let touched_gpu0 = BTreeSet::from(["gpu0".to_string()]);
        let a1 = (&o1, o1_pins, 1usize, now + 900.0, false);
        let a2 = (&o2, o2_pins, 0usize, now + 10.0 * h, true);
        assert!(
            !pool_surplus_ok_at_time(
                &elig_gpu,
                &["gpu0"],
                &[&a1, &a2],
                "gpu",
                0,
                &BTreeSet::new(),
                &touched_gpu0,
                None,
                false,
            ),
            "pool_surplus_ok_at_time must count touched soft-pin member gpu0 in avail_before"
        );

        // 1b. Blocker repro 2 (seed, no limit) + partly-used seed variant.
        let mut al2 = HashMap::new();
        insert_alloc(&mut al2, 1, "export-mem", vec![0]);
        insert_alloc(&mut al2, 2, "moa", vec![0]);
        let held2 = vec![
            held_t(1, &["export-mem"], Some(1800.0)),
            held_t(2, &["moa"], Some(h)),
        ];
        let s1 = q(10, &["sparks:8"], Some(600));
        let s2 = q(11, &["cassowary", "export-mem"], Some(600));
        let sk = q(12, &["cassowary"], None);
        let qs2 = vec![s1.clone(), s2.clone(), sk.clone()];
        assert!(
            eval(&sk, &held2, &qs2, &al2).is_none(),
            "blocker repro 2: unbounded cassowary must be refused behind sparks:8 + cassowary,export-mem"
        );
        let mut al2_pu = al2.clone();
        insert_alloc(&mut al2_pu, 3, "cassowary", vec![0]);
        let mut held2_pu = held2.clone();
        held2_pu.push(held_t(3, &["cassowary"], None));
        assert!(
            eval(&sk, &held2_pu, &qs2, &al2_pu).is_none(),
            "blocker repro 2 (partly used): unbounded 1/3 cassowary must also be refused"
        );

        // 2. Important repro: unrestricted older pool waiters use the per-waiter dual-use seed
        // exemption (never summed together); allowlisted waiters remain checked jointly.
        for (a, b) in [("sparks:4", "sparks:4"), ("sparks:4", "sparks:2"), ("sparks:6", "sparks:1")] {
            let mut al3 = HashMap::new();
            insert_alloc(&mut al3, 1, "gpu0", vec![0]);
            insert_alloc(&mut al3, 1, "gpu1", vec![0]);
            let held3 = vec![held_t(1, &["gpu0", "gpu1"], None)];
            let base = vec![q(10, &["gpu:1", a], None), q(11, &["gpu:1", b], None)];
            for kr in [&["kakapo"][..], &["kakapo", "kakapo-gpu"], &["build", "cassowary"]] {
                for mr in [None, Some(600)] {
                    let mut qs3 = base.clone();
                    let k3 = q(12, kr, mr);
                    qs3.push(k3.clone());
                    assert!(
                        eval(&k3, &held3, &qs3, &al3).is_some(),
                        "behind gpu:1+{a} and gpu:1+{b}, seed build {kr:?} (max_run={mr:?}) must grant"
                    );
                }
            }
        }
        // Mixed unrestricted + allowlisted states.
        let mut al_mix = HashMap::new();
        insert_alloc(&mut al_mix, 1, "gpu0", vec![0]);
        insert_alloc(&mut al_mix, 2, "gpu1", vec![0]);
        let held_mix = vec![held_t(1, &["gpu0"], None), held_t(2, &["gpu1"], None)];
        let k_kakapo = q(20, &["kakapo"], None);
        let k_cassowary = q(20, &["cassowary"], None);
        let mix_ok = vec![
            q(10, &["gpu0", "sparks:4"], None),
            q(11, &["gpu1", "sparks:4"], None),
            with_allow(q(12, &["gpu0", "sparks:1"], None), "sparks", &["kakapo", "rhea"]),
            k_kakapo.clone(),
        ];
        assert!(
            eval(&k_kakapo, &held_mix, &mix_ok, &al_mix).is_some(),
            "two unrestricted sparks:4 + non-blocking allowlisted sparks:1 must not stall kakapo"
        );
        let mix_block = vec![
            q(10, &["gpu0", "sparks:4"], None),
            with_allow(q(11, &["gpu0", "sparks:1"], None), "sparks", &["kakapo", "rhea"]),
            with_allow(q(12, &["gpu1", "sparks:1"], None), "sparks", &["rhea"]),
            k_kakapo.clone(),
        ];
        assert!(
            eval(&k_kakapo, &held_mix, &mix_block, &al_mix).is_none(),
            "overlapping allowlisted waiters must still reserve kakapo alongside unrestricted sparks:4"
        );
        assert!(
            eval(&k_cassowary, &held_mix, &mix_block, &al_mix).is_some(),
            "cassowary remains free when overlapping allowlists only compete for {{kakapo,rhea}}"
        );
        // Dropped unrestricted waiter pinning rhea must stay visible as a soft pin when an
        // allowlisted waiter competing for {rhea, kakapo} is kept.
        let mix_pin = vec![
            q(10, &["gpu0", "rhea", "sparks:1"], None),
            with_allow(q(11, &["gpu1", "sparks:1"], None), "sparks", &["rhea", "kakapo"]),
            k_kakapo.clone(),
        ];
        assert!(
            eval(&k_kakapo, &held_mix, &mix_pin, &al_mix).is_none(),
            "unrestricted pin on rhea must prevent allowlisted {{rhea,kakapo}} from freeing kakapo"
        );
        // Two unrestricted waiters where one pins rhea and the other asks for sparks:6 still match
        // the per-waiter 050762d rule (5 >= 1 and 6 >= 6).
        let unres_pin = vec![
            q(10, &["gpu0", "rhea", "sparks:1"], None),
            q(11, &["gpu1", "sparks:6"], None),
            k_kakapo.clone(),
        ];
        assert!(
            eval(&k_kakapo, &held_mix, &unres_pin, &al_mix).is_some(),
            "unrestricted waiters must match per-waiter 050762d rule without cross-waiter pin removal"
        );
        // Deterministic 500-case parity check of active_older_pool_waiters_for with empty allowlists
        // against the legacy 050762d per-waiter dual-use seed formula.
        let sparks_pool = ws.allocatable_pool("sparks").unwrap();
        let elig_all = sparks_pool.members.clone();
        let touched_kak = BTreeSet::from(["kakapo".to_string()]);
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |k: usize| -> usize {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % k as u64) as usize
        };
        for _ in 0..500 {
            let mut older = Vec::new();
            let nq = 1 + next(5);
            for idx in 0..nq {
                let sc = 1 + next(8);
                let mut toks = vec![format!("sparks:{sc}")];
                if next(4) == 0 {
                    toks.push(["moa", "rhea", "kiwi"][next(3)].to_string());
                }
                let tr: Vec<&str> = toks.iter().map(String::as_str).collect();
                older.push(q(10 + idx as i64, &tr, None));
            }
            let refs: Vec<&ResourceTicket> = older.iter().collect();
            let got = active_older_pool_waiters_for(
                &ws, "sparks", sparks_pool, 0, &touched_kak, &refs, &elig_all,
            );
            let cap1_cnt_fn = |pins: &BTreeSet<String>| {
                elig_all
                    .iter()
                    .filter(|m| ws.resource_capacity(m) == 1 && !pins.contains(*m))
                    .count()
            };
            let expected_seqs: Vec<i64> = refs
                .iter()
                .filter_map(|o| {
                    let (oc, op) = ws.parse_ticket_tokens(&o.resources);
                    let cnt = op.get("sparks").copied().unwrap_or(0);
                    let pins = ticket_pinned_members_in_pool(&oc, sparks_pool);
                    (cnt.saturating_sub(cap1_cnt_fn(&pins)) > 0).then_some(o.seq)
                })
                .collect();
            let got_seqs: Vec<i64> = got.contending.iter().map(|(o, _, _)| o.seq).collect();
            assert_eq!(got_seqs, expected_seqs);
            assert!(got.soft_pin_waiters.is_empty());
        }

        // 3. Nit picker repro: older-ticket named host cassowary is excluded from DFS search
        // when non-named hosts suffice (picks ostrich, matching 050762d).
        let mut al4 = HashMap::new();
        for host in ["gpu0", "gpu1", "moa", "rhea", "kiwi", "emu", "dodo"] {
            insert_alloc(&mut al4, 1, host, vec![0]);
        }
        let held4 = vec![held_t(
            1,
            &["gpu0", "gpu1", "moa", "rhea", "kiwi", "emu", "dodo"],
            Some(h),
        )];
        let kp = q(12, &["sparks:1"], Some(600));
        let q4 = vec![
            q(10, &["gpu:2", "sparks:6"], None),
            q(11, &["gpu0", "cassowary"], None),
            kp.clone(),
        ];
        let g4 = eval(&kp, &held4, &q4, &al4).expect("sparks:1 --max-run 600 must backfill");
        assert_eq!(
            g4.0,
            vec!["ostrich".to_string()],
            "picker must avoid older-ticket named host cassowary when unpinned hosts exist"
        );
        // Fallback: if non-named hosts are fewer than requested count, named host may still be picked.
        let mut al4_fb = al4.clone();
        insert_alloc(&mut al4_fb, 1, "kakapo", vec![0, 1, 2]);
        insert_alloc(&mut al4_fb, 1, "kakapo-gpu", vec![0]);
        let held4_fb = vec![held_t(
            1,
            &["gpu0", "gpu1", "moa", "rhea", "kiwi", "emu", "dodo", "kakapo", "kakapo-gpu"],
            Some(h),
        )];
        let kp2 = q(12, &["sparks:2"], Some(600));
        let q4_fb = vec![q(11, &["gpu0", "cassowary"], None), kp2.clone()];
        let g4_fb = eval(&kp2, &held4_fb, &q4_fb, &al4_fb)
            .expect("fallback must still allow picking cassowary when unpinned hosts < count");
        assert!(g4_fb.0.contains(&"ostrich".to_string()));
        assert!(g4_fb.0.contains(&"cassowary".to_string()));

        // 4. Nit warning dedup: repeated loads of the same corrupt (seq, field, err) warn once.
        let test_seq = 900_620_301i64;
        assert!(should_warn_corrupt_ticket_field(test_seq, "pool_allow_json", "bad json"));
        assert!(!should_warn_corrupt_ticket_field(test_seq, "pool_allow_json", "bad json"));
        assert!(should_warn_corrupt_ticket_field(test_seq, "pool_prefer_json", "bad json"));
        assert!(!should_warn_corrupt_ticket_field(test_seq, "pool_prefer_json", "bad json"));
        assert!(should_warn_corrupt_ticket_field(test_seq, "pool_allow_json", "other err"));

        // 5. Nit corrupt ticket with pressure_check lock fails fast with explicit error instead of
        // waiting until --wait expires.
        assert_eq!(
            ws.config.resources.definitions["maxq-build"].pressure_check,
            Some(true)
        );
        let (pid, ticks) = current_pid_and_ticks();
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, stop_grace_secs, created_at, no_backfill, pool_allow_json)
             VALUES (50, '[\"maxq-build\",\"sparks:1\"]', 0, 0, 'queued', ?1, ?2, 'grok', 'bad', 10, '2027-01-01T00:00:00Z', 0, '{bad')",
            params![pid, ticks],
        )
        .unwrap();
        let err = can_ticket_grant_now_with_opts(
            &ws,
            &mut conn,
            50,
            &lock_vec(&["maxq-build", "sparks:1"]),
            &[],
            false,
            false,
            None,
            false,
            10,
            false,
            &HashSet::new(),
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("corrupt pool_allow_json on ticket #50"),
            "expected explicit corrupt pool_allow_json error, got: {msg}"
        );

        // 6. Review #6211 nit fixes (`fix_probe.diff`):
        // 6a. `kept_unrestricted` non-empty must keep allowlisted waiter (#10) alive so
        //     unbounded `cassowary` (#12) cannot slip past `gpu1+sparks:7` (#11).
        let mut al6a = HashMap::new();
        insert_alloc(&mut al6a, 1, "gpu0", vec![0]);
        insert_alloc(&mut al6a, 2, "gpu1", vec![0]);
        let held6a = vec![held_t(1, &["gpu0"], Some(1800.0)), held_t(2, &["gpu1"], Some(2400.0))];
        let k6a = q(12, &["cassowary"], None);
        let q6a = vec![
            with_allow(q(10, &["gpu0", "sparks:1"], None), "sparks", &["kakapo"]),
            q(11, &["gpu1", "sparks:7"], None),
            k6a.clone(),
        ];
        assert!(
            eval(&k6a, &held6a, &q6a, &al6a).is_none(),
            "review #6211 nit: allowlisted waiter must stay active when kept_unrestricted is non-empty"
        );

        // 6b. When fewer unnamed hosts are free than `count` and no allowlist applies,
        //     take candidates in order (unnamed hosts first, named ones last).
        let mut al6b = HashMap::new();
        insert_alloc(&mut al6b, 1, "dodo", vec![0]);
        insert_alloc(&mut al6b, 1, "gpu0", vec![0]);
        insert_alloc(&mut al6b, 1, "export-mem", vec![0]);
        let held6b = vec![held_t(1, &["dodo", "gpu0", "export-mem"], Some(h))];
        let k6b = q(14, &["sparks:4"], Some(600));
        let q6b = vec![
            q(10, &["gpu0", "cassowary", "rhea"], None),
            q(11, &["export-mem", "kakapo"], None),
            q(12, &["export-mem", "moa"], None),
            q(13, &["gpu0", "sparks:3"], None),
            k6b.clone(),
        ];
        let g6b = eval(&k6b, &held6b, &q6b, &al6b)
            .expect("sparks:4 --max-run 600 must backfill in review #6211 nit 6b");
        for unnamed in ["emu", "kiwi", "ostrich"] {
            assert!(
                g6b.0.contains(&unnamed.to_string()),
                "expected unnamed host {unnamed} before named hosts, got: {:?}",
                g6b.0
            );
        }
        assert_eq!(g6b.0.len(), 4);
        assert!(
            !g6b.0.contains(&"cassowary".to_string()) && !g6b.0.contains(&"kakapo".to_string()),
            "must not prefer dual-use named hosts ahead of unnamed/dedicated hosts: {:?}",
            g6b.0
        );
    }

    #[test]
    fn item_1799_disjoint_concrete_pin_does_not_veto_sparks_backfill() {
        let (_tmp, ws, _conn) = setup_ws(ROCE_8SPARK_TOML, true);
        let now = 1_800_000_000.0;
        let iso = |t: f64| {
            chrono::DateTime::<chrono::Utc>::from_timestamp(t as i64, 0)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        let q = |seq: i64, resources: &[&str], max_run: Option<i64>| {
            let mut t = make_pool_ticket(seq, resources, "queued", seq, seq, max_run, None, None, None);
            t.stop_grace_secs = 10;
            t.created_at = iso(now - 60.0);
            t
        };
        let held_t = |seq: i64, resources: &[&str], rel_in: Option<f64>| {
            let mut t = make_pool_ticket(
                seq,
                resources,
                "held",
                seq,
                seq,
                rel_in.map(|x| x as i64),
                rel_in.map(|x| now + x),
                None,
                None,
            );
            t.stop_grace_secs = 10;
            t
        };
        let with_allow = |mut t: ResourceTicket, pool: &str, ms: &[&str]| {
            t.pool_allow.insert(pool.to_string(), lock_vec(ms));
            t
        };
        let eval = |t: &ResourceTicket,
                    held: &[ResourceTicket],
                    queued: &[ResourceTicket],
                    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>| {
            evaluate_grant_eligibility_core(
                &ws,
                t.seq,
                &t.resources,
                t.exclusive,
                t.is_gate,
                t.max_run_secs.map(|x| x as u64),
                t.no_backfill,
                t.stop_grace_secs as u64,
                false,
                &HashSet::new(),
                held,
                queued,
                allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                &t.pool_prefer,
                &t.pool_allow,
                now,
                true,
            )
            .map(|(c, b, _)| (c.into_keys().collect::<Vec<_>>(), b))
        };

        // 1. Exact live incident #45407 / #57415:
        //    gpu0+gpu1 held bounded (rel_in = 10_211s), kakapo held unbounded (3/3 or 1/3),
        //    cassowary held unbounded, all 6 dedicated Sparks (moa..ostrich) completely free.
        //    Older queued:
        //      #57389: gpu:2 + sparks:4 (max_run = 2100)
        //      #57399: concrete pin on kakapo (o_count == 0, W == None)
        //      #57414: gpu:1 + sparks:2 (max_run = 4800)
        //    Younger:
        //      #57415: sparks:1 (max_run = 5400) -> MUST backfill onto one of moa..ostrich!
        let fungible: HashSet<&str> = ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich"]
            .into_iter()
            .collect();
        for kakapo_slots in [vec![0, 1, 2], vec![0]] {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 57377, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 57377, "gpu1", vec![0]);
            insert_alloc(&mut allocs, 57269, "kakapo", kakapo_slots.clone());
            insert_alloc(&mut allocs, 57270, "cassowary", vec![0, 1, 2]);
            let held = vec![
                held_t(57377, &["gpu0", "gpu1"], Some(10_211.0)),
                held_t(57269, &["kakapo"], None),
                held_t(57270, &["cassowary"], None),
            ];
            let q57389 = q(57389, &["gpu:2", "sparks:4"], Some(2100));
            let q57399 = q(57399, &["kakapo"], None);
            let q57414 = q(57414, &["gpu:1", "sparks:2"], Some(4800));
            let q57415 = q(57415, &["sparks:1"], Some(5400));
            let queued = vec![
                q57389.clone(),
                q57399.clone(),
                q57414.clone(),
                q57415.clone(),
            ];

            let (granted, bf_ahead) = eval(&q57415, &held, &queued, &allocs).expect(
                "item #1799: #57415 (sparks:1 --max-run 5400) MUST backfill onto a free fungible Spark despite unrelated kakapo pin #57399",
            );
            assert_eq!(granted.len(), 1);
            assert!(
                fungible.contains(granted[0].as_str()),
                "must pick one of moa..ostrich, got: {granted:?}"
            );
            assert_eq!(bf_ahead, Some(57389));

            // Unbounded sparks:1 MUST still be blocked (6 free == 4 + 2 needed by #57389 + #57414).
            let q57415_unb = q(57415, &["sparks:1"], None);
            let queued_unb = vec![
                q57389.clone(),
                q57399.clone(),
                q57414.clone(),
                q57415_unb.clone(),
            ];
            assert!(
                eval(&q57415_unb, &held, &queued_unb, &allocs).is_none(),
                "unbounded sparks:1 must not bypass #57389 + #57414 via surplus"
            );

            // Bounded sparks:1 exceeding W(#57389) = 10_211s MUST still be blocked.
            let q57415_long = q(57415, &["sparks:1"], Some(11_000));
            let queued_long = vec![
                q57389.clone(),
                q57399.clone(),
                q57414.clone(),
                q57415_long.clone(),
            ];
            assert!(
                eval(&q57415_long, &held, &queued_long, &allocs).is_none(),
                "sparks:1 exceeding W(#57389) must still be refused"
            );

            // Verify #57399 (kakapo) grants immediately with zero delay when #57269 releases
            // kakapo while #57415 is holding its backfilled Spark!
            let held_after = vec![
                held_t(57377, &["gpu0", "gpu1"], Some(10_211.0)),
                held_t(57270, &["cassowary"], None),
                held_t(57415, &[granted[0].as_str()], Some(5415.0)),
            ];
            let mut allocs_after = HashMap::new();
            insert_alloc(&mut allocs_after, 57377, "gpu0", vec![0]);
            insert_alloc(&mut allocs_after, 57377, "gpu1", vec![0]);
            insert_alloc(&mut allocs_after, 57270, "cassowary", vec![0, 1, 2]);
            insert_alloc(&mut allocs_after, 57415, &granted[0], vec![0]);
            let queued_after = vec![q57389.clone(), q57399.clone(), q57414.clone()];
            let (g_kak, bf_kak) = eval(&q57399, &held_after, &queued_after, &allocs_after)
                .expect("#57399 (kakapo) must grant immediately once #57269 releases kakapo");
            assert_eq!(g_kak, vec!["kakapo".to_string()]);
            assert!(bf_kak.is_none());
        }

        // 1b. Deadline parity in `compute_blocking_deadlines_core`:
        //     When cassowary is bounded (rel_in = 10_211s) and #57399 (kakapo) has a finite
        //     max_run=600 (giving finishes[#57399] = now + 615 so t_fifo_all(#57415) > now),
        //     #57415's backfill shortcut at cand_t = now MUST succeed -> W(#57415) == None!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 57377, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 57377, "gpu1", vec![0]);
            insert_alloc(&mut allocs, 57269, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 57270, "cassowary", vec![0, 1, 2]);
            let held = vec![
                held_t(57377, &["gpu0", "gpu1"], Some(10_211.0)),
                held_t(57269, &["kakapo"], None),
                held_t(57270, &["cassowary"], Some(10_211.0)),
            ];
            let queued = vec![
                q(57389, &["gpu:2", "sparks:4"], Some(2100)),
                q(57399, &["kakapo"], Some(600)),
                q(57414, &["gpu:1", "sparks:2"], Some(4800)),
                q(57415, &["sparks:1"], Some(5400)),
            ];
            let w = compute_blocking_deadlines_core(
                &ws,
                &held,
                &queued,
                &allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                57416,
                now,
            );
            assert_eq!(
                w[&57415], None,
                "compute_blocking_deadlines_core must see #57415 can backfill at now (W == None)"
            );
        }

        // 2. Negative boundary: ONLY free Spark is `moa`, pinned by unbounded O (waiting on
        //    unbounded gpu0). Younger K (sparks:1 --max-run 5400) MUST BE BLOCKED!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            for host in ["rhea", "kiwi", "emu", "dodo", "ostrich", "kakapo-gpu", "cassowary-gpu"] {
                insert_alloc(&mut allocs, 2, host, vec![0]);
            }
            insert_alloc(&mut allocs, 2, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 2, "cassowary", vec![0, 1, 2]);
            let held = vec![
                held_t(1, &["gpu0"], None),
                held_t(
                    2,
                    &[
                        "rhea",
                        "kiwi",
                        "emu",
                        "dodo",
                        "ostrich",
                        "kakapo",
                        "kakapo-gpu",
                        "cassowary",
                        "cassowary-gpu",
                    ],
                    Some(10_000.0),
                ),
            ];
            let o_moa = q(10, &["gpu0", "moa"], None);
            let k_s1 = q(11, &["sparks:1"], Some(5400));
            assert!(
                eval(&k_s1, &held, &[o_moa.clone(), k_s1.clone()], &allocs).is_none(),
                "must NEVER steal O's pinned Spark moa when moa is the only free Spark and W(O) == None"
            );

            // Free rhea alongside moa, and add a younger counted waiter C (gpu:2 + sparks:1, W=10_000):
            // K picks rhea (avoiding moa), O is older than C so O has no older pool waiters,
            // and K backfills cleanly onto rhea while moa stays untouched for O!
            let mut allocs2 = allocs.clone();
            allocs2.get_mut(&2).unwrap().remove("rhea");
            insert_alloc(&mut allocs2, 2, "gpu1", vec![0]);
            let mut held2 = held.clone();
            held2[1].resources = lock_vec(&[
                "gpu1",
                "kiwi",
                "emu",
                "dodo",
                "ostrich",
                "kakapo",
                "kakapo-gpu",
                "cassowary",
                "cassowary-gpu",
            ]);
            let c_s1 = q(11, &["gpu:2", "sparks:1"], Some(1000));
            let k_s1_2 = q(12, &["sparks:1"], Some(5400));
            let (g2, bf2) = eval(&k_s1_2, &held2, &[o_moa, c_s1, k_s1_2.clone()], &allocs2)
                .expect("when rhea is also free and O (moa) is older than C, K must backfill onto rhea");
            assert_eq!(g2, vec!["rhea".to_string()]);
            assert_eq!(bf2, Some(11));
        }

        // 3. Negative boundary: O pins kakapo AND C (sparks:7) genuinely needs kakapo!
        // 3a. C (seq 10, gpu:2+sparks:7, W=10_000) is older than O (seq 11, kakapo, W=None);
        //     7 non-kakapo Sparks are free, kakapo held unbounded. Taking moa for K would drop
        //     non-kakapo free Sparks from 7 to 6 < 7, delaying unbounded O once kakapo frees!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 1, "gpu1", vec![0]);
            insert_alloc(&mut allocs, 2, "kakapo", vec![0, 1, 2]);
            let held = vec![
                held_t(1, &["gpu0", "gpu1"], Some(10_000.0)),
                held_t(2, &["kakapo"], None),
            ];
            let c7 = q(10, &["gpu:2", "sparks:7"], Some(2000));
            let o_kak = q(11, &["kakapo"], None);
            let k_s1 = q(12, &["sparks:1"], Some(5400));
            assert!(
                eval(&k_s1, &held, &[c7.clone(), o_kak.clone(), k_s1.clone()], &allocs).is_none(),
                "must block K when taking a Spark would break unbounded O (kakapo)'s surplus against older sparks:7"
            );

            // Deadline parity: when O has max_run=600 (finishes = now + 615), K also cannot shortcut!
            let o_kak_b = q(11, &["kakapo"], Some(600));
            let w = compute_blocking_deadlines_core(
                &ws,
                &held,
                &[c7, o_kak_b, k_s1],
                &allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                99,
                now,
            );
            assert!(
                w[&12].is_some(),
                "compute_blocking_deadlines_core must also refuse backfill shortcut when O's surplus against sparks:7 breaks"
            );
        }

        // 3b. O (seq 10, kakapo, W=None) and C (seq 11, sparks:7, no GPU lock, cassowary held
        //     bounded 10_000, kakapo held unbounded -> W(C) == None): K MUST still respect W(C)==None!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 2, "cassowary", vec![0, 1, 2]);
            let held = vec![
                held_t(1, &["kakapo"], None),
                held_t(2, &["cassowary"], Some(10_000.0)),
            ];
            let o_kak = q(10, &["kakapo"], None);
            let c7 = q(11, &["sparks:7"], None);
            let k_s1 = q(12, &["sparks:1"], Some(5400));
            assert!(
                eval(&k_s1, &held, &[o_kak, c7, k_s1.clone()], &allocs).is_none(),
                "must respect W(sparks:7) == None when sparks:7 is waiting directly on unbounded kakapo"
            );
        }

        // 4. Negative boundary: K has `--pool-allow sparks=kakapo`, O pins kakapo (W == None)
        //    -> K MUST STILL BE BLOCKED, and deadlines must match!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "export-mem", vec![0]);
            let held = vec![held_t(1, &["export-mem"], None)];
            let o_kak = q(10, &["export-mem", "kakapo"], None);
            let k_allow = with_allow(q(11, &["sparks:1"], Some(5400)), "sparks", &["kakapo"]);
            assert!(
                eval(&k_allow, &held, &[o_kak, k_allow.clone()], &allocs).is_none(),
                "sparks:1 --pool-allow sparks=kakapo must still be blocked by older kakapo pin O"
            );

            // Deadline parity: export-mem bounded 1000s, O max_run=600 (finishes=1615),
            // K allow={kakapo} max_run=3000 (> 1000) -> K cannot backfill at now (W == 1615)!
            let held_b = vec![held_t(1, &["export-mem"], Some(1000.0))];
            let o_kak_b = q(10, &["export-mem", "kakapo"], Some(600));
            let k_allow_b = with_allow(q(11, &["sparks:1"], Some(3000)), "sparks", &["kakapo"]);
            let w = compute_blocking_deadlines_core(
                &ws,
                &held_b,
                &[o_kak_b, k_allow_b],
                &allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                99,
                now,
            );
            assert_eq!(w[&11], Some(now + 1615.0));
        }

        // 5. Indirect cap=1 concrete-pin surplus interaction (both unsafe and safe cases):
        // 5a. Unsafe: only {moa, rhea} free; C (seq 10, gpu:1+sparks:1, W=10_000), O (seq 11,
        //     moa+export-mem, W=None), K (seq 12, sparks:1 --max-run 1000). Taking rhea would
        //     block O behind C when export-mem releases -> K MUST BE BLOCKED!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 1, "gpu1", vec![0]);
            for host in ["kiwi", "emu", "dodo", "ostrich", "kakapo-gpu", "cassowary-gpu"] {
                insert_alloc(&mut allocs, 1, host, vec![0]);
            }
            insert_alloc(&mut allocs, 1, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 1, "cassowary", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 2, "export-mem", vec![0]);
            let held = vec![
                held_t(
                    1,
                    &[
                        "gpu0",
                        "gpu1",
                        "kiwi",
                        "emu",
                        "dodo",
                        "ostrich",
                        "kakapo",
                        "kakapo-gpu",
                        "cassowary",
                        "cassowary-gpu",
                    ],
                    Some(10_000.0),
                ),
                held_t(2, &["export-mem"], None),
            ];
            let c1 = q(10, &["gpu:1", "sparks:1"], Some(1000));
            let o_moa = q(11, &["moa", "export-mem"], None);
            let k_s1 = q(12, &["sparks:1"], Some(1000));
            assert!(
                eval(&k_s1, &held, &[c1, o_moa, k_s1.clone()], &allocs).is_none(),
                "must block K when taking rhea would break O (moa)'s surplus against older C (sparks:1)"
            );
        }

        // 5b. Safe: 5 non-moa Sparks free {rhea, kiwi, emu, dodo, ostrich}, moa held unbounded;
        //     C1 (seq 10, gpu:2+sparks:4, W=10_000), O (seq 11, moa, W=None), C2 (seq 12,
        //     gpu:1+sparks:2, W=11_800), K (seq 13, sparks:1 --max-run 5400).
        //     After K takes rhea, 4 free Sparks still saturate C1 (sparks:4), so O (moa) is
        //     mathematically unaffected -> K backfills onto rhea, and O grants as soon as moa frees!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 1, "gpu1", vec![0]);
            insert_alloc(&mut allocs, 2, "moa", vec![0]);
            insert_alloc(&mut allocs, 3, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 4, "cassowary", vec![0, 1, 2]);
            let held = vec![
                held_t(1, &["gpu0", "gpu1"], Some(10_000.0)),
                held_t(2, &["moa"], None),
                held_t(3, &["kakapo"], None),
                held_t(4, &["cassowary"], None),
            ];
            let c1 = q(10, &["gpu:2", "sparks:4"], Some(2000));
            let o_moa = q(11, &["moa"], None);
            let c2 = q(12, &["gpu:1", "sparks:2"], Some(4000));
            let k_s1 = q(13, &["sparks:1"], Some(5400));
            let (g, bf) = eval(&k_s1, &held, &[c1.clone(), o_moa.clone(), c2.clone(), k_s1.clone()], &allocs)
                .expect("when 4 free Sparks remain for older C1 (sparks:4) after K takes rhea, K must backfill");
            assert_eq!(g, vec!["rhea".to_string()]);
            assert_eq!(bf, Some(10));

            // Once moa frees while K still holds rhea, O (moa) MUST grant immediately via surplus!
            let held_after = vec![
                held_t(1, &["gpu0", "gpu1"], Some(10_000.0)),
                held_t(3, &["kakapo"], None),
                held_t(4, &["cassowary"], None),
                held_t(13, &["rhea"], Some(5415.0)),
            ];
            let mut allocs_after = allocs.clone();
            allocs_after.remove(&2);
            insert_alloc(&mut allocs_after, 13, "rhea", vec![0]);
            let (g_moa, bf_moa) = eval(&o_moa, &held_after, &[c1, o_moa.clone(), c2], &allocs_after)
                .expect("O (moa) must still grant immediately via surplus while K holds rhea");
            assert_eq!(g_moa, vec!["moa".to_string()]);
            assert!(bf_moa.is_none());
        }

        // 6. Negative boundary: mixed explicit pin + count K (`kakapo, sparks:1`) colliding with
        //    unbounded O (`kakapo`), AND companion pin O (`kakapo-gpu`), AND concrete Part B overlap
        //    (`export-mem`).
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "export-mem", vec![0]);
            let held = vec![held_t(1, &["export-mem"], None)];
            let o_kak = q(10, &["export-mem", "kakapo"], None);
            let k_mixed = q(11, &["kakapo", "sparks:1"], Some(5400));
            assert!(
                eval(&k_mixed, &held, &[o_kak.clone(), k_mixed.clone()], &allocs).is_none(),
                "mixed kakapo+sparks:1 touching O's kakapo pin must be blocked"
            );

            // Concrete Part B overlap on export-mem (free export-mem? wait: hold gpu0 for O so
            // export-mem is free and Part B must still catch export-mem overlap!).
            let mut allocs_b = HashMap::new();
            insert_alloc(&mut allocs_b, 1, "gpu0", vec![0]);
            let held_b = vec![held_t(1, &["gpu0"], None)];
            let o_em = q(10, &["gpu0", "export-mem", "kakapo"], None);
            let k_em = q(11, &["export-mem", "sparks:1"], Some(5400));
            assert!(
                eval(&k_em, &held_b, &[o_em, k_em.clone()], &allocs_b).is_none(),
                "Part B must still block K when K overlaps O on non-pool concrete lock export-mem"
            );

            // Companion pin O (`kakapo-gpu`, unbounded): K (`sparks:1`) picking moa backfills,
            // while K (`sparks:1 --pool-allow sparks=kakapo`) is blocked!
            let mut allocs_c = HashMap::new();
            insert_alloc(&mut allocs_c, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs_c, 1, "gpu1", vec![0]);
            insert_alloc(&mut allocs_c, 2, "kakapo-gpu", vec![0]);
            insert_alloc(&mut allocs_c, 3, "cassowary", vec![0, 1, 2]);
            let held_c = vec![
                held_t(1, &["gpu0", "gpu1"], Some(10_000.0)),
                held_t(2, &["kakapo-gpu"], None),
                held_t(3, &["cassowary"], None),
            ];
            let c4 = q(10, &["gpu:2", "sparks:4"], Some(2000));
            let o_kgpu = q(11, &["kakapo-gpu"], None);
            let c2 = q(12, &["gpu:1", "sparks:2"], Some(4000));
            let k_free = q(13, &["sparks:1"], Some(5400));
            let (gc, bfc) = eval(
                &k_free,
                &held_c,
                &[c4.clone(), o_kgpu.clone(), c2.clone(), k_free.clone()],
                &allocs_c,
            )
            .expect("unrelated companion pin kakapo-gpu must not veto sparks:1 backfill onto moa");
            assert!(fungible.contains(gc[0].as_str()));
            assert_eq!(bfc, Some(10));

            let mut allocs_c2 = allocs_c.clone();
            allocs_c2.remove(&2);
            insert_alloc(&mut allocs_c2, 2, "export-mem", vec![0]);
            let held_c2 = vec![
                held_t(1, &["gpu0", "gpu1"], Some(10_000.0)),
                held_t(2, &["export-mem"], None),
                held_t(3, &["cassowary"], None),
            ];
            let o_kgpu2 = q(11, &["export-mem", "kakapo-gpu"], None);
            let k_allow_kak =
                with_allow(q(13, &["sparks:1"], Some(5400)), "sparks", &["kakapo"]);
            assert!(
                eval(
                    &k_allow_kak,
                    &held_c2,
                    &[c4, o_kgpu2, c2, k_allow_kak.clone()],
                    &allocs_c2
                )
                .is_none(),
                "sparks:1 --pool-allow sparks=kakapo must still be blocked by companion pin kakapo-gpu"
            );
        }

        // 7. Deterministic 300-case randomized non-interference oracle test:
        //    Whenever K (counted sparks:1 / sparks:2 with bounded max_run) is granted via EASY
        //    backfill, verify that EVERY older feasible concrete-pin waiter O on sparks whose
        //    W(O) is None or < my_rel(K):
        //      (a) shares zero touched sparks with K, and
        //      (b) if O becomes grantable when the held leases holding O's own locks release
        //          WITHOUT K, then O MUST STILL be grantable WITH K holding its backfilled slots!
        {
            let sparks_pool = ws.allocatable_pool("sparks").unwrap();
            let spark_names = ["moa", "rhea", "kiwi", "emu", "dodo", "ostrich", "cassowary", "kakapo"];
            let mut rng = 0x1799_CAFE_BABE_1234u64;
            let mut next = |k: usize| -> usize {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % k as u64) as usize
            };
            let mut checked_backfills = 0usize;
            for case in 0..300usize {
                let mut held: Vec<ResourceTicket> = Vec::new();
                let mut allocs: HashMap<i64, HashMap<String, Vec<i64>>> = HashMap::new();
                let mut next_seq = 1i64;

                // Always hold gpu0+gpu1 bounded so counted gpu+sparks waiters queue with finite W.
                let gpu_rel = 8_000.0 + (next(4) as f64) * 1_000.0;
                held.push(held_t(next_seq, &["gpu0", "gpu1"], Some(gpu_rel)));
                insert_alloc(&mut allocs, next_seq, "gpu0", vec![0]);
                insert_alloc(&mut allocs, next_seq, "gpu1", vec![0]);
                next_seq += 1;

                // Optionally hold export-mem unbounded or bounded.
                if next(2) == 0 {
                    let em_rel = if next(2) == 0 { None } else { Some(500.0 + (next(5) as f64) * 1000.0) };
                    held.push(held_t(next_seq, &["export-mem"], em_rel));
                    insert_alloc(&mut allocs, next_seq, "export-mem", vec![0]);
                    next_seq += 1;
                }

                // Hold 0..4 sparks randomly (mix of unbounded and bounded, 1/3 or 3/3 on dual-use).
                let mut held_sparks: HashSet<&str> = HashSet::new();
                let n_hold = next(5);
                for _ in 0..n_hold {
                    let sp = spark_names[next(spark_names.len())];
                    if !held_sparks.insert(sp) {
                        continue;
                    }
                    let rel = if next(2) == 0 { None } else { Some(4_000.0 + (next(8) as f64) * 1000.0) };
                    held.push(held_t(next_seq, &[sp], rel));
                    let slots = if (sp == "kakapo" || sp == "cassowary") && next(2) == 0 {
                        vec![0]
                    } else if sp == "kakapo" || sp == "cassowary" {
                        vec![0, 1, 2]
                    } else {
                        vec![0]
                    };
                    insert_alloc(&mut allocs, next_seq, sp, slots);
                    next_seq += 1;
                }

                // Build 2..5 older queued tickets (mix of counted gpu+sparks and concrete pins).
                let mut queued: Vec<ResourceTicket> = Vec::new();
                let n_older = 2 + next(4);
                for _ in 0..n_older {
                    let seq = next_seq;
                    next_seq += 1;
                    if next(2) == 0 {
                        // Counted waiter.
                        let sc = 1 + next(7);
                        let gc = 1 + next(2);
                        let mut toks = vec![format!("gpu:{gc}"), format!("sparks:{sc}")];
                        if next(5) == 0 {
                            toks.push("export-mem".to_string());
                        }
                        let tr: Vec<&str> = toks.iter().map(String::as_str).collect();
                        let mr = if next(3) == 0 { None } else { Some(1200 + (next(4) as i64) * 600) };
                        let mut t = q(seq, &tr, mr);
                        if next(4) == 0 && sc <= 3 {
                            let start = next(spark_names.len() - sc);
                            let allow_slice = &spark_names[start..start + sc + next(2).min(spark_names.len() - start - sc)];
                            t = with_allow(t, "sparks", allow_slice);
                        }
                        queued.push(t);
                    } else {
                        // Concrete pin waiter on a spark (or companion).
                        let sp = spark_names[next(spark_names.len())];
                        let mut toks = vec![if sp == "kakapo" && next(3) == 0 {
                            "kakapo-gpu"
                        } else {
                            sp
                        }];
                        if next(2) == 0 {
                            toks.push("export-mem");
                        }
                        let mr = if next(2) == 0 { None } else { Some(600) };
                        queued.push(q(seq, &toks, mr));
                    }
                }

                // Younger candidate K: sparks:1 or sparks:2 with bounded max_run.
                let k_seq = next_seq;
                let k_cnt = 1 + next(2);
                let k_tok = format!("sparks:{k_cnt}");
                let k_mr = 600 + (next(6) as i64) * 1000;
                let k_t = q(k_seq, &[k_tok.as_str()], Some(k_mr));
                queued.push(k_t.clone());

                let Some((k_chosen, k_bf, k_rel)) = evaluate_grant_eligibility_core(
                    &ws,
                    k_t.seq,
                    &k_t.resources,
                    false,
                    false,
                    Some(k_mr as u64),
                    false,
                    k_t.stop_grace_secs as u64,
                    false,
                    &HashSet::new(),
                    &held,
                    &queued,
                    &allocs,
                    &BTreeMap::new(),
                    &HashMap::new(),
                    &k_t.pool_prefer,
                    &k_t.pool_allow,
                    now,
                    true,
                ) else {
                    continue;
                };
                let w_with_k = compute_blocking_deadlines_core(
                    &ws,
                    &held,
                    &queued,
                    &allocs,
                    &BTreeMap::new(),
                    &HashMap::new(),
                    k_seq + 1,
                    now,
                );
                assert_eq!(
                    w_with_k.get(&k_seq).copied().flatten(),
                    None,
                    "case {case}: K #{k_seq} granted at now ({k_chosen:?}, bf={k_bf:?}) but compute_blocking_deadlines_core predicted {:?}",
                    w_with_k.get(&k_seq)
                );
                let Some(_) = k_bf else {
                    continue;
                };
                checked_backfills += 1;
                let my_rel = k_rel.expect("bounded backfill must have release_by");
                let w_map = &w_with_k;
                let mut k_touched_sparks: BTreeSet<String> = BTreeSet::new();
                for res in k_chosen.keys() {
                    if let Some((pn, _, owner)) = ws.pool_owning_resource(res) {
                        if pn == "sparks" {
                            k_touched_sparks.insert(owner.to_string());
                        }
                    }
                }

                for o in queued.iter().filter(|t| t.seq < k_seq) {
                    let (o_conc, o_pools) = ws.parse_ticket_tokens(&o.resources);
                    if o_pools.get("sparks").copied().unwrap_or(0) > 0 {
                        continue;
                    }
                    let o_pins = ticket_pinned_members_in_pool(&o_conc, sparks_pool);
                    if o_pins.is_empty() {
                        continue;
                    }
                    let o_w = w_map.get(&o.seq).copied().flatten();
                    if o_w.is_some_and(|dl| my_rel <= dl) {
                        continue;
                    }
                    // (a) K must not touch any of O's pinned sparks.
                    assert!(
                        k_touched_sparks.is_disjoint(&o_pins),
                        "case {case}: K ({k_chosen:?}) touched O #{o_seq}'s pinned sparks {o_pins:?} despite W(O)={o_w:?} < my_rel={my_rel}",
                        o_seq = o.seq
                    );

                    // (b) Release all currently-held leases blocking O's own locks (concrete + companions):
                    //     if O grants immediately WITHOUT K, O MUST STILL grant immediately WITH K!
                    let mut o_lock_set: HashSet<String> = o_conc.iter().cloned().collect();
                    for pm in &o_pins {
                        o_lock_set.insert(pm.clone());
                        if let Some(comps) = sparks_pool.member_companions.get(pm) {
                            o_lock_set.extend(comps.iter().cloned());
                        }
                    }
                    let released_seqs: HashSet<i64> = allocs
                        .iter()
                        .filter(|(_, rmap)| rmap.keys().any(|r| o_lock_set.contains(r)))
                        .map(|(&s, _)| s)
                        .collect();
                    let held_free_o: Vec<ResourceTicket> = held
                        .iter()
                        .filter(|h| !released_seqs.contains(&h.seq))
                        .cloned()
                        .collect();
                    let allocs_free_o: HashMap<i64, HashMap<String, Vec<i64>>> = allocs
                        .iter()
                        .filter(|(s, _)| !released_seqs.contains(s))
                        .map(|(&s, m)| (s, m.clone()))
                        .collect();
                    let queued_without_k: Vec<ResourceTicket> = queued
                        .iter()
                        .filter(|t| t.seq != k_seq)
                        .cloned()
                        .collect();

                    let o_grants_without_k =
                        eval(o, &held_free_o, &queued_without_k, &allocs_free_o).is_some();
                    if o_grants_without_k {
                        let mut held_with_k = held_free_o;
                        let mut k_held = k_t.clone();
                        k_held.state = "held".to_string();
                        k_held.release_by_epoch = Some(my_rel);
                        k_held.granted_resources = Some(k_chosen.keys().cloned().collect());
                        held_with_k.push(k_held);
                        let mut allocs_with_k = allocs_free_o;
                        allocs_with_k.insert(
                            k_seq,
                            k_chosen
                                .iter()
                                .map(|(r, s)| (r.clone(), s.clone()))
                                .collect(),
                        );
                        let o_grants_with_k =
                            eval(o, &held_with_k, &queued_without_k, &allocs_with_k).is_some();
                        assert!(
                            o_grants_with_k,
                            "case {case}: NON-INTERFERENCE VIOLATION! O #{} ({:?}) granted without K, but was blocked when K held {:?} (W(O)={:?}, my_rel={:?})",
                            o.seq, o.resources, k_chosen, o_w, my_rel
                        );
                    }
                }
            }
            assert!(
                checked_backfills > 20,
                "randomized non-interference oracle should exercise many backfills, got {checked_backfills}"
            );
        }
    }

    #[test]
    fn item_1799_r2_shared_allocation_across_multiple_pin_predecessors() {
        let (_tmp, ws, _conn) = setup_ws(ROCE_8SPARK_TOML, true);
        let now = 1_800_000_000.0;
        let iso = |t: f64| {
            chrono::DateTime::<chrono::Utc>::from_timestamp(t as i64, 0)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        let q = |seq: i64, resources: &[&str], max_run: Option<i64>| {
            let mut t = make_pool_ticket(seq, resources, "queued", seq, seq, max_run, None, None, None);
            t.stop_grace_secs = 10;
            t.created_at = iso(now - 60.0);
            t
        };
        let held_t = |seq: i64, resources: &[&str], rel_in: Option<f64>| {
            let mut t = make_pool_ticket(
                seq,
                resources,
                "held",
                seq,
                seq,
                rel_in.map(|x| x as i64),
                rel_in.map(|x| now + x),
                None,
                None,
            );
            t.stop_grace_secs = 10;
            t
        };
        let with_allow = |mut t: ResourceTicket, pool: &str, ms: &[&str]| {
            t.pool_allow.insert(pool.to_string(), lock_vec(ms));
            t
        };
        let eval = |t: &ResourceTicket,
                    held: &[ResourceTicket],
                    queued: &[ResourceTicket],
                    allocs: &HashMap<i64, HashMap<String, Vec<i64>>>| {
            evaluate_grant_eligibility_core(
                &ws,
                t.seq,
                &t.resources,
                t.exclusive,
                t.is_gate,
                t.max_run_secs.map(|x| x as u64),
                t.no_backfill,
                t.stop_grace_secs as u64,
                false,
                &HashSet::new(),
                held,
                queued,
                allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                &t.pool_prefer,
                &t.pool_allow,
                now,
                true,
            )
            .map(|(c, b, _)| (c.into_keys().collect::<Vec<_>>(), b))
        };

        // 1. Exact Review #6328 single-slot (n_t = 1) negative case:
        //    Free sparks at now: {rhea, dodo}.
        //    - C1 (#10, gpu:1 + sparks:1 allow={rhea, kiwi}, W = 10_000)
        //    - O1 (#11, kiwi, W = None, max_run = 600): requires rhea free (so t must take dodo).
        //    - M  (#12, rhea + gpu0, W = 10_000): non-blocking pin for t (dur 1015 <= 10_000),
        //      placing rhea into O2's soft-pin set so O2's avail_o = {dodo}.
        //    - C2 (#13, gpu:1 + sparks:1 allow={dodo, emu}, W = 10_000)
        //    - O2 (#14, emu, W = None, max_run = 600): requires dodo free (so t must take rhea).
        //    - t  (#15, sparks:1 --max-run 1000):
        //      T_t = {dodo} preserves O1 only; T_t = {rhea} preserves O2 only.
        //      No single allocation preserves both -> BOTH admission and deadlines must reject now!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 1, "gpu1", vec![0]);
            for host in ["moa", "ostrich", "kakapo-gpu", "cassowary-gpu"] {
                insert_alloc(&mut allocs, 1, host, vec![0]);
            }
            insert_alloc(&mut allocs, 1, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 1, "cassowary", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 2, "kiwi", vec![0]);
            insert_alloc(&mut allocs, 3, "emu", vec![0]);
            let held = vec![
                held_t(
                    1,
                    &[
                        "gpu0",
                        "gpu1",
                        "moa",
                        "ostrich",
                        "kakapo",
                        "kakapo-gpu",
                        "cassowary",
                        "cassowary-gpu",
                    ],
                    Some(10_000.0),
                ),
                held_t(2, &["kiwi"], None),
                held_t(3, &["emu"], None),
            ];
            let c1 = with_allow(q(10, &["gpu:1", "sparks:1"], Some(1000)), "sparks", &["rhea", "kiwi"]);
            let o1 = q(11, &["kiwi"], Some(600));
            let m_mid = q(12, &["rhea", "gpu0"], Some(600));
            let c2 = with_allow(q(13, &["gpu:1", "sparks:1"], Some(1000)), "sparks", &["dodo", "emu"]);
            let o2 = q(14, &["emu"], Some(600));
            let t_k = q(15, &["sparks:1"], Some(1000));
            let queued = vec![
                c1.clone(),
                o1.clone(),
                m_mid.clone(),
                c2.clone(),
                o2.clone(),
                t_k.clone(),
            ];

            assert!(
                eval(&t_k, &held, &queued, &allocs).is_none(),
                "admission must reject t when no single member satisfies both O1 and O2"
            );
            let w = compute_blocking_deadlines_core(
                &ws,
                &held,
                &queued,
                &allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                16,
                now,
            );
            assert!(
                w[&15].is_some(),
                "Review #6328 regression: compute_blocking_deadlines_core must NOT commit cand_t=now when O1 needs dodo and O2 needs rhea, got w={w:?}"
            );

            // 2. Paired single-slot positive case: free a third member `moa` (and add C3 sparks:3
            //    so surplus still fails and counted_pool_backfill_clears_ahead is exercised).
            //    One shared member T_t = {moa} preserves BOTH O1 (C1->rhea) and O2 (C2->dodo)!
            let mut allocs_pos = allocs.clone();
            allocs_pos.get_mut(&1).unwrap().remove("moa");
            let mut held_pos = held.clone();
            held_pos[0].resources = lock_vec(&[
                "gpu0",
                "gpu1",
                "ostrich",
                "kakapo",
                "kakapo-gpu",
                "cassowary",
                "cassowary-gpu",
            ]);
            let c3 = q(15, &["gpu:1", "sparks:3"], Some(1000));
            let t_pos = q(16, &["sparks:1"], Some(1000));
            let queued_pos = vec![c1.clone(), o1.clone(), m_mid.clone(), c2.clone(), o2.clone(), c3.clone(), t_pos.clone()];

            let w_pos = compute_blocking_deadlines_core(
                &ws,
                &held_pos,
                &queued_pos,
                &allocs_pos,
                &BTreeMap::new(),
                &HashMap::new(),
                17,
                now,
            );
            assert_eq!(
                w_pos[&16], None,
                "paired positive case: shared member moa preserves both O1 and O2 -> W(t) must be None"
            );
            let (g_pos, bf_pos) = eval(&t_pos, &held_pos, &queued_pos, &allocs_pos)
                .expect("paired positive case: admission must grant t on shared member moa");
            assert_eq!(g_pos, vec!["moa".to_string()]);
            assert_eq!(bf_pos, Some(10));

            // Non-interference check: releasing kiwi lets O1 grant immediately while t holds moa,
            // and releasing emu lets O2 grant immediately while t holds moa!
            let q_without_t = vec![c1, o1.clone(), m_mid, c2, o2.clone(), c3];
            for (rel_seq, pin_ticket, pin_name) in [(2i64, &o1, "kiwi"), (3i64, &o2, "emu")] {
                let mut held_after: Vec<ResourceTicket> = held_pos
                    .iter()
                    .filter(|h| h.seq != rel_seq)
                    .cloned()
                    .collect();
                held_after.push(held_t(16, &["moa"], Some(1015.0)));
                let mut allocs_after = allocs_pos.clone();
                allocs_after.remove(&rel_seq);
                insert_alloc(&mut allocs_after, 16, "moa", vec![0]);
                let (gp, bfp) = eval(pin_ticket, &held_after, &q_without_t, &allocs_after)
                    .unwrap_or_else(|| {
                        panic!("predecessor {pin_name} must grant immediately while t holds moa")
                    });
                assert_eq!(gp, vec![pin_name.to_string()]);
                assert!(bfp.is_none());
            }
        }

        // 3. Multi-slot (n_t = 2) DFS negative & paired positive case:
        //    Free sparks: {moa, rhea, dodo, ostrich}.
        //    - C1 (#10, gpu:1 + sparks:2 allow={moa, rhea, dodo, kiwi}, W = 10_000)
        //    - O1 (#11, kiwi, W = None, max_run = 600): every singleton in {moa, rhea, dodo}
        //      passes O1 individually, but NO 2-subset of {moa, rhea, dodo} preserves O1.
        //    - M  (#12, moa + rhea + dodo + gpu0, W = 10_000): non-blocking pins hiding
        //      {moa, rhea, dodo} from O2's avail_o.
        //    - C2 (#13, gpu:1 + sparks:1 allow={ostrich, emu}, W = 10_000)
        //    - O2 (#14, emu, W = None, max_run = 600): forbids ostrich alone.
        //    - t  (#15, sparks:2 --max-run 1000):
        //      Single-member filter eliminates ostrich, leaving {moa, rhea, dodo} (len 3 > need 2)
        //      -> enters DFS -> every 2-subset breaks O1 -> must reject cand_t=now!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 1, "gpu1", vec![0]);
            insert_alloc(&mut allocs, 1, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 1, "kakapo-gpu", vec![0]);
            insert_alloc(&mut allocs, 1, "cassowary", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 1, "cassowary-gpu", vec![0]);
            insert_alloc(&mut allocs, 2, "kiwi", vec![0]);
            insert_alloc(&mut allocs, 3, "emu", vec![0]);
            let held = vec![
                held_t(
                    1,
                    &["gpu0", "gpu1", "kakapo", "kakapo-gpu", "cassowary", "cassowary-gpu"],
                    Some(10_000.0),
                ),
                held_t(2, &["kiwi"], None),
                held_t(3, &["emu"], None),
            ];
            let c1 = with_allow(
                q(10, &["gpu:1", "sparks:2"], Some(1000)),
                "sparks",
                &["moa", "rhea", "dodo", "kiwi"],
            );
            let o1 = q(11, &["kiwi"], Some(600));
            let m_mid = q(12, &["moa", "rhea", "dodo", "gpu0"], Some(600));
            let c2 = with_allow(
                q(13, &["gpu:1", "sparks:1"], Some(1000)),
                "sparks",
                &["ostrich", "emu"],
            );
            let o2 = q(14, &["emu"], Some(600));
            let t_k = q(15, &["sparks:2"], Some(1000));
            let queued = vec![
                c1.clone(),
                o1.clone(),
                m_mid.clone(),
                c2.clone(),
                o2.clone(),
                t_k.clone(),
            ];

            assert!(eval(&t_k, &held, &queued, &allocs).is_none());
            let w = compute_blocking_deadlines_core(
                &ws,
                &held,
                &queued,
                &allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                16,
                now,
            );
            assert!(
                w[&15].is_some(),
                "n_t=2 DFS case: no pair preserves both O1 and O2 -> W(t) must be Some, got {w:?}"
            );

            // Paired positive n_t=2 case A: free cassowary + cassowary-gpu (with C3 sparks:5
            // blocking surplus). Shared pair {cassowary, moa} leaves {rhea, dodo} for C1 and
            // ostrich for C2 -> deadlines accept cand_t=now (W == None) even for unrestricted t!
            let mut allocs_pos = allocs.clone();
            allocs_pos.get_mut(&1).unwrap().remove("cassowary");
            allocs_pos.get_mut(&1).unwrap().remove("cassowary-gpu");
            let mut held_pos = held.clone();
            held_pos[0].resources = lock_vec(&["gpu0", "gpu1", "kakapo", "kakapo-gpu"]);
            let c3 = q(15, &["gpu:1", "sparks:5"], Some(1000));
            let t_pos_unr = q(16, &["sparks:2"], Some(1000));
            let queued_pos_unr = vec![
                c1.clone(),
                o1.clone(),
                m_mid.clone(),
                c2.clone(),
                o2.clone(),
                c3.clone(),
                t_pos_unr,
            ];
            let w_pos_unr = compute_blocking_deadlines_core(
                &ws,
                &held_pos,
                &queued_pos_unr,
                &allocs_pos,
                &BTreeMap::new(),
                &HashMap::new(),
                17,
                now,
            );
            assert_eq!(
                w_pos_unr[&16], None,
                "n_t=2 paired positive case: shared pair {{cassowary, moa}} satisfies O1 and O2 -> W(t) must be None"
            );

            // Paired positive n_t=2 case B: admission parity with {cassowary, moa} explicitly
            // selected via --pool-allow sparks=cassowary,moa.
            let t_pos = with_allow(
                q(16, &["sparks:2"], Some(1000)),
                "sparks",
                &["cassowary", "moa"],
            );
            let queued_pos = vec![c1, o1, m_mid, c2, o2, c3, t_pos.clone()];
            let (g_pos, bf_pos) = eval(&t_pos, &held_pos, &queued_pos, &allocs_pos)
                .expect("n_t=2 paired positive case: admission must grant t on cassowary,moa");
            assert!(g_pos.iter().any(|r| r == "cassowary"));
            assert!(g_pos.iter().any(|r| r == "moa"));
            assert_eq!(bf_pos, Some(10));
        }

        // 4. Exact allows_surplus parity when an older demand cannot reach O's pin:
        //    Free: {moa, rhea}. C1 (allow={moa}), C2 (allow={rhea, kiwi}), O (kiwi, max_run=600),
        //    t (sparks:1 allow={moa} --max-run 1000).
        //    Removing moa drops both avail_before and avail_after by 1 (C1 cannot reach kiwi),
        //    so O's allows_surplus(used_after_k={moa}) still holds (1 >= 1). Both admission and
        //    compute_blocking_deadlines_core must agree that t can backfill at now!
        {
            let mut allocs = HashMap::new();
            insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
            insert_alloc(&mut allocs, 1, "gpu1", vec![0]);
            for host in ["emu", "dodo", "ostrich", "kakapo-gpu", "cassowary-gpu"] {
                insert_alloc(&mut allocs, 1, host, vec![0]);
            }
            insert_alloc(&mut allocs, 1, "kakapo", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 1, "cassowary", vec![0, 1, 2]);
            insert_alloc(&mut allocs, 2, "kiwi", vec![0]);
            let held = vec![
                held_t(
                    1,
                    &[
                        "gpu0",
                        "gpu1",
                        "emu",
                        "dodo",
                        "ostrich",
                        "kakapo",
                        "kakapo-gpu",
                        "cassowary",
                        "cassowary-gpu",
                    ],
                    Some(10_000.0),
                ),
                held_t(2, &["kiwi"], None),
            ];
            let c1 = with_allow(q(10, &["gpu:1", "sparks:1"], Some(1000)), "sparks", &["moa"]);
            let c2 = with_allow(q(11, &["gpu:1", "sparks:1"], Some(1000)), "sparks", &["rhea", "kiwi"]);
            let o1 = q(12, &["kiwi"], Some(600));
            let t_k = with_allow(q(13, &["sparks:1"], Some(1000)), "sparks", &["moa"]);
            let queued = vec![c1, c2, o1, t_k.clone()];

            let (g, bf) = eval(&t_k, &held, &queued, &allocs)
                .expect("admission must grant t on moa since C1 cannot reach O's pin kiwi");
            assert_eq!(g, vec!["moa".to_string()]);
            assert_eq!(bf, Some(10));
            let w = compute_blocking_deadlines_core(
                &ws,
                &held,
                &queued,
                &allocs,
                &BTreeMap::new(),
                &HashMap::new(),
                14,
                now,
            );
            assert_eq!(
                w[&13], None,
                "compute_blocking_deadlines_core must match admission (W == None) when C1 cannot reach O's pin"
            );
        }

        // 5. 300-case deterministic randomized multi-predecessor brute-force subset oracle:
        //    Directly compares `counted_pool_backfill_clears_ahead` against an independent
        //    exhaustive enumeration over ALL `n_t`-subsets of `free_at \ pinned_t \ forbidden_pins`
        //    allowed by `t_allow`, validating each blocking concrete-pin predecessor via
        //    `PoolOlderContention::allows_surplus` on the exact `used_after_t` map!
        {
            let sparks_pool = ws.allocatable_pool("sparks").unwrap();
            let elig_names: Vec<String> = sparks_pool.members.clone();
            let mut rng = 0x6328_1799_ABCD_EF01u64;
            let mut next = |k: usize| -> usize {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % k as u64) as usize
            };

            fn subsets_of_size<'a>(
                items: &[&'a str],
                k: usize,
                start: usize,
                cur: &mut Vec<&'a str>,
                out: &mut Vec<Vec<&'a str>>,
            ) {
                if cur.len() == k {
                    out.push(cur.clone());
                    return;
                }
                let rem = k - cur.len();
                if items.len() - start < rem {
                    return;
                }
                for i in start..=(items.len() - rem) {
                    cur.push(items[i]);
                    subsets_of_size(items, k, i + 1, cur, out);
                    cur.pop();
                }
            }

            let mut true_cases = 0usize;
            let mut false_cases = 0usize;
            let mut multi_pred_conflict_rejections = 0usize;

            for case in 0..300usize {
                let mut prev_tickets: Vec<ResourceTicket> = Vec::new();
                let mut starts: HashMap<i64, f64> = HashMap::new();
                let mut finishes: HashMap<i64, f64> = HashMap::new();
                let mut next_seq = 10i64;
                let dur = 1015.0;

                // Pick 2..6 free members at cand_t = now.
                let mut free_at: Vec<&str> = Vec::new();
                for m in &elig_names {
                    if next(10) < 6 {
                        free_at.push(m.as_str());
                    }
                }
                if free_at.len() < 2 {
                    free_at = vec![elig_names[0].as_str(), elig_names[1].as_str()];
                }

                // Generate 2..4 interleaved blocks of:
                //   optional counted waiter (allowlisted, W=10_000)
                //   + concrete-pin waiter (blocking W=None OR non-blocking W=10_000).
                let n_blocks = 2 + next(3);
                for b in 0..n_blocks {
                    // Older counted waiter with narrow allowlist to trigger interesting matchings.
                    if next(4) != 0 {
                        let seq = next_seq;
                        next_seq += 1;
                        let cnt = 1 + next(2);
                        let tok = format!("sparks:{cnt}");
                        let mut ct = q(seq, &["gpu:1", tok.as_str()], Some(1000));
                        if next(5) != 0 {
                            let allow_sz = (cnt + 1 + next(3)).min(elig_names.len());
                            let mut allow_set: Vec<&str> = Vec::new();
                            while allow_set.len() < allow_sz {
                                let cand = elig_names[next(elig_names.len())].as_str();
                                if !allow_set.contains(&cand) {
                                    allow_set.push(cand);
                                }
                            }
                            ct = with_allow(ct, "sparks", &allow_set);
                        }
                        starts.insert(seq, now + 10_000.0);
                        finishes.insert(seq, now + 11_015.0);
                        prev_tickets.push(ct);
                    }

                    // Concrete pin waiter (either blocking O_i with W=None, or non-blocking M with W=10_000).
                    let seq = next_seq;
                    next_seq += 1;
                    let pin_cnt = if next(4) == 0 { 2 } else { 1 };
                    let mut pin_toks: Vec<&str> = Vec::new();
                    while pin_toks.len() < pin_cnt {
                        let m = elig_names[next(elig_names.len())].as_str();
                        if !pin_toks.contains(&m) {
                            pin_toks.push(m);
                        }
                    }
                    let is_blocking = b < 2 || next(2) == 0;
                    if !is_blocking {
                        pin_toks.push("gpu0");
                        starts.insert(seq, now + 10_000.0);
                        finishes.insert(seq, now + 10_615.0);
                    } else {
                        starts.insert(seq, now);
                        finishes.insert(seq, now + 615.0);
                    }
                    prev_tickets.push(q(seq, &pin_toks, Some(600)));
                }

                let n_t = 1 + next(3);
                let mut pinned_t: BTreeSet<String> = BTreeSet::new();
                if next(4) == 0 && !free_at.is_empty() {
                    pinned_t.insert(free_at[next(free_at.len())].to_string());
                }
                let t_allow_vec: Option<Vec<String>> = if next(3) == 0 {
                    let allow_sz = (n_t + 1 + next(4)).min(elig_names.len());
                    let mut v: Vec<String> = Vec::new();
                    while v.len() < allow_sz {
                        let cand = elig_names[next(elig_names.len())].clone();
                        if !v.contains(&cand) {
                            v.push(cand);
                        }
                    }
                    Some(v)
                } else {
                    None
                };
                let t_allow = t_allow_vec.as_deref();
                let t_prefer: Vec<String> = if next(2) == 0 {
                    vec![elig_names[next(elig_names.len())].clone()]
                } else {
                    Vec::new()
                };

                let prev_refs: Vec<&ResourceTicket> = prev_tickets.iter().collect();
                let pool_cont = active_older_pool_waiters_for(
                    &ws,
                    "sparks",
                    sparks_pool,
                    n_t,
                    &pinned_t,
                    &prev_refs,
                    &elig_names,
                );
                let mut prev_pool: Vec<(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> =
                    pool_cont
                        .contending
                        .into_iter()
                        .map(|(p, pins, pn)| (p, pins, pn, finishes[&p.seq], false))
                        .collect();
                for (p, pins) in pool_cont.soft_pin_waiters {
                    prev_pool.push((p, pins, 0, finishes[&p.seq], true));
                }
                let ahead_refs: Vec<&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> =
                    prev_pool.iter().collect();

                let actual = counted_pool_backfill_clears_ahead(
                    &ws,
                    "sparks",
                    sparks_pool,
                    &elig_names,
                    &free_at,
                    &ahead_refs,
                    &prev_refs,
                    &starts,
                    &finishes,
                    now,
                    now,
                    dur,
                    n_t,
                    &pinned_t,
                    &t_prefer,
                    t_allow,
                );

                // Independent brute-force oracle:
                let mut forbidden: BTreeSet<&str> = BTreeSet::new();
                let mut blocking_pins: Vec<(&ResourceTicket, &BTreeSet<String>)> = Vec::new();
                let mut counted_blocks = false;
                for &&(prev, ref pins, pn, _, _) in &ahead_refs {
                    if now + dur <= starts[&prev.seq] {
                        continue;
                    }
                    if pn > 0 {
                        counted_blocks = true;
                        break;
                    }
                    for pm in pins {
                        forbidden.insert(pm.as_str());
                    }
                    blocking_pins.push((prev, pins));
                }

                let cands: Vec<&str> = free_at
                    .iter()
                    .copied()
                    .filter(|m| {
                        !pinned_t.contains(*m)
                            && !forbidden.contains(*m)
                            && t_allow.is_none_or(|a| a.iter().any(|x| x == *m))
                    })
                    .collect();

                let mut all_subsets: Vec<Vec<&str>> = Vec::new();
                if !counted_blocks
                    && !pinned_t.iter().any(|pm| forbidden.contains(pm.as_str()))
                    && cands.len() >= n_t
                {
                    let mut cur = Vec::with_capacity(n_t);
                    subsets_of_size(&cands, n_t, 0, &mut cur, &mut all_subsets);
                }

                // Precompute per-predecessor `PoolOlderContention` for brute-force evaluation.
                let pred_checks: Vec<(&BTreeSet<String>, PoolOlderContention<'_>)> = blocking_pins
                    .iter()
                    .map(|&(prev, o_pins)| {
                        let older_than_o: Vec<&ResourceTicket> = prev_refs
                            .iter()
                            .copied()
                            .filter(|p| p.seq < prev.seq && prev.enclosing_gate_seq != Some(p.seq))
                            .collect();
                        let oc = active_older_pool_waiters_for(
                            &ws,
                            "sparks",
                            sparks_pool,
                            0,
                            o_pins,
                            &older_than_o,
                            &elig_names,
                        );
                        (o_pins, oc)
                    })
                    .collect();

                let subset_ok_for_pred =
                    |subset: &[&str], o_pins: &BTreeSet<String>, oc: &PoolOlderContention<'_>| -> bool {
                        if oc.contending.is_empty() {
                            return true;
                        }
                        let mut used: HashMap<&str, usize> = HashMap::new();
                        for m in &elig_names {
                            let is_free_after = free_at.contains(&m.as_str())
                                && !pinned_t.contains(m)
                                && !subset.contains(&m.as_str());
                            if !is_free_after {
                                used.insert(m.as_str(), ws.resource_capacity(m));
                            }
                        }
                        oc.allows_surplus(&ws, sparks_pool, &elig_names, o_pins, &used)
                    };

                let oracle = !all_subsets.is_empty()
                    && all_subsets.iter().any(|subset| {
                        pred_checks
                            .iter()
                            .all(|(o_pins, oc)| subset_ok_for_pred(subset, o_pins, oc))
                    });

                let expected = if oracle {
                    SharedSubsetSearch::Found
                } else {
                    SharedSubsetSearch::ExhaustedNone
                };
                assert_eq!(
                    actual, expected,
                    "case {case}: counted_pool_backfill_clears_ahead ({actual:?}) != brute-force oracle ({expected:?})! free_at={free_at:?}, n_t={n_t}, pinned_t={pinned_t:?}, t_allow={t_allow:?}"
                );

                if oracle {
                    true_cases += 1;
                } else {
                    false_cases += 1;
                    if !all_subsets.is_empty()
                        && pred_checks.len() >= 2
                        && pred_checks.iter().all(|(o_pins, oc)| {
                            all_subsets
                                .iter()
                                .any(|subset| subset_ok_for_pred(subset, o_pins, oc))
                        })
                    {
                        multi_pred_conflict_rejections += 1;
                    }
                }
            }

            assert!(true_cases > 20, "oracle should exercise true cases, got {true_cases}");
            assert!(false_cases > 20, "oracle should exercise false cases, got {false_cases}");
            assert!(
                multi_pred_conflict_rejections > 0,
                "oracle should exercise multi-predecessor incompatible-subset rejections (Review #6328), got {multi_pred_conflict_rejections}"
            );
        }
    }

    #[test]
    fn item_1799_r3_shared_subset_budget_exceeded_is_distinct_and_conservative() {
        // 1. Direct unit tests for `find_shared_subset_with_budget` 3-state semantics:
        //    Only `{c, d}` is a valid 2-subset of `[a, b, c, d]` (every singleton passes, all
        //    pairs involving `a` or `b` fail constraint 0).
        let cands: Vec<(&str, Vec<usize>)> = vec![
            ("a", vec![0]),
            ("b", vec![0]),
            ("c", vec![0]),
            ("d", vec![0]),
        ];
        let only_cd_valid = |_ci: usize, chosen: &[&str]| -> bool {
            chosen.len() < 2 || (!chosen.contains(&"a") && !chosen.contains(&"b"))
        };
        let none_valid = |_ci: usize, chosen: &[&str]| -> bool { chosen.len() < 2 };

        // Tiny budgets (1..7) cannot reach `{c, d}` (visit #8: a=1, ab=2, ac=3, ad=4, b=5, bc=6,
        // bd=7, c=8, cd=9 -> visit #9) and MUST return `BudgetExceeded`, NEVER `ExhaustedNone`.
        for tiny_budget in [0usize, 1, 2, 4, 7, 8] {
            assert_eq!(
                find_shared_subset_with_budget(&cands, 2, tiny_budget, &only_cd_valid),
                SharedSubsetSearch::BudgetExceeded,
                "budget={tiny_budget} stops before reaching valid subset {{c, d}} and must report BudgetExceeded"
            );
        }
        // Sufficient budget (exact visit #9 and larger) finds `{c, d}`.
        assert_eq!(
            find_shared_subset_with_budget(&cands, 2, 9, &only_cd_valid),
            SharedSubsetSearch::Found,
            "exact visit budget reaching valid subset {{c, d}} must return Found"
        );
        assert_eq!(
            find_shared_subset_with_budget(&cands, 2, 64, &only_cd_valid),
            SharedSubsetSearch::Found
        );

        // When NO valid subset exists:
        // - hitting budget on the very last branch (`c -> d` at visit #9) still propagates
        //   `BudgetExceeded` when budget is 8 (unvisited leaf `cd`),
        // - exact exhaustive visit count (9) and larger return `ExhaustedNone`.
        assert_eq!(
            find_shared_subset_with_budget(&cands, 2, 8, &none_valid),
            SharedSubsetSearch::BudgetExceeded,
            "budget exhaustion on the final recursive branch must propagate BudgetExceeded, not ExhaustedNone"
        );
        assert_eq!(
            find_shared_subset_with_budget(&cands, 2, 9, &none_valid),
            SharedSubsetSearch::ExhaustedNone,
            "exhaustive search finishing on the exact final visit with no unvisited branches must return ExhaustedNone"
        );
        assert_eq!(
            find_shared_subset_with_budget(&cands, 2, 64, &none_valid),
            SharedSubsetSearch::ExhaustedNone
        );

        // 2. Real-budget (`SHARED_SUBSET_MAX_DFS_VISITS = 4096`) end-to-end test in
        //    `counted_pool_backfill_clears_ahead` + `compute_blocking_deadlines_core`:
        //    Build a synthetic 16-member pool `big` (`m00..m14` free + `p0` held unbounded) plus
        //    a second pool `zzpool` (alphabetically after `big`, `z0` free + `z1` held unbounded)
        //    and concrete locks `gpu0` (held until now+10_000) and `aux0` (free).
        //    - C_a (#10): gpu0 + big:8 allow={m02..m14} (cannot reach p0)
        //    - C_b (#11): gpu0 + big:2 allow={m00..m14, p0} (can reach p0)
        //    - O   (#12): p0 (blocking pin, W = None, finishes = now + 615)
        //      O's surplus holds iff `max(0, |{m02..m14} \ T| - 8) + |{m00, m01} \ T| >= 2`.
        //    - t   (#13): aux0 + big:6 --max-run 1000 (`t_fifo_all = now + 615 > t_held_all = now`)
        //      Every 6-subset containing `m00` or `m01` fails O (only at depth 5/6!), while
        //      `{m02, m03, m04, m05, m06, m07}` succeeds! `first_pick` ({m00..m05}) fails, and the
        //      DFS visits 5010 failing nodes in the `m00`/`m01` subtrees before finding
        //      `{m02..m07}` on visit #5011 (> 4096)!
        let mut toml = String::from(
            r#"[project]
name = "pool1799-r3-budget"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu0", "aux0", "z0", "z1", "p0", "m00", "m01", "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11", "m12", "m13", "m14"]
compat_env_prefix = "CUTEAFD_HW"

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.aux0]
capacity = 1

[resources.definitions.z0]
capacity = 1

[resources.definitions.z1]
capacity = 1

[resources.definitions.p0]
capacity = 1
"#,
        );
        for i in 0..15 {
            toml.push_str(&format!("\n[resources.definitions.m{i:02}]\ncapacity = 1\n"));
        }
        toml.push_str(
            r#"
[resources.pools.big]
allocatable = true
members = ["m00", "m01", "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11", "m12", "m13", "m14", "p0"]
export_env = "PEERSWARM_BIG_HOSTS"
exclusive_members = true

[resources.pools.zzpool]
allocatable = true
members = ["z0", "z1"]
export_env = "PEERSWARM_ZZ_HOSTS"
exclusive_members = true
"#,
        );
        let (_tmp, ws, _conn) = setup_ws(&toml, true);
        let now = 1_800_000_000.0;
        let iso = |t: f64| {
            chrono::DateTime::<chrono::Utc>::from_timestamp(t as i64, 0)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        };
        let q = |seq: i64, resources: &[&str], max_run: Option<i64>| {
            let mut t = make_pool_ticket(seq, resources, "queued", seq, seq, max_run, None, None, None);
            t.stop_grace_secs = 10;
            t.created_at = iso(now);
            t
        };
        let held_t = |seq: i64, resources: &[&str], rel_in: Option<f64>| {
            let mut t = make_pool_ticket(
                seq,
                resources,
                "held",
                seq,
                seq,
                rel_in.map(|x| x as i64),
                rel_in.map(|x| now + x),
                None,
                None,
            );
            t.stop_grace_secs = 10;
            t
        };
        let with_allow = |mut t: ResourceTicket, pool: &str, ms: &[&str]| {
            t.pool_allow.insert(pool.to_string(), lock_vec(ms));
            t
        };

        let mut allocs = HashMap::new();
        insert_alloc(&mut allocs, 1, "gpu0", vec![0]);
        insert_alloc(&mut allocs, 2, "p0", vec![0]);
        insert_alloc(&mut allocs, 3, "z1", vec![0]);
        let held = vec![
            held_t(1, &["gpu0"], Some(10_000.0)),
            held_t(2, &["p0"], None),
            held_t(3, &["z1"], None),
        ];

        let ca_allow: Vec<&str> = vec![
            "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11", "m12", "m13",
            "m14",
        ];
        let cb_allow: Vec<&str> = vec![
            "m00", "m01", "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11",
            "m12", "m13", "m14", "p0",
        ];
        let c_a = with_allow(q(10, &["gpu0", "big:8"], Some(1000)), "big", &ca_allow);
        let c_b = with_allow(q(11, &["gpu0", "big:2"], Some(1000)), "big", &cb_allow);
        let o_pin = q(12, &["p0"], Some(600));
        let t_big = q(13, &["aux0", "big:6"], Some(1000));
        // Younger ticket `u` waiting ONLY on `t_big` via concrete lock `aux0`: verifies that
        // `BudgetExceeded` does NOT fabricate a `#1326` projected finish occupancy (`now + 1015`)
        // for `t_big`.
        let mut u_after_t = q(14, &["aux0"], None);
        u_after_t.no_backfill = true;

        // 2a. Verify directly that `counted_pool_backfill_clears_ahead` hits `BudgetExceeded` at
        //     the real 4096-visit cutoff (and at 5010), while visit #5011 proves a valid subset!
        let big_pool = ws.allocatable_pool("big").unwrap();
        let elig_names = big_pool.members.clone();
        let free_at: Vec<&str> = big_pool
            .members
            .iter()
            .filter(|m| m.as_str() != "p0")
            .map(String::as_str)
            .collect();
        let prev_refs: Vec<&ResourceTicket> = vec![&c_a, &c_b, &o_pin];
        let mut starts = HashMap::new();
        let mut finishes = HashMap::new();
        starts.insert(10, now + 10_000.0);
        finishes.insert(10, now + 11_015.0);
        starts.insert(11, now + 10_000.0);
        finishes.insert(11, now + 11_015.0);
        starts.insert(12, now);
        finishes.insert(12, now + 615.0);
        let pool_cont = active_older_pool_waiters_for(
            &ws,
            "big",
            big_pool,
            6,
            &BTreeSet::new(),
            &prev_refs,
            &elig_names,
        );
        let mut prev_pool: Vec<(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> = pool_cont
            .contending
            .into_iter()
            .map(|(p, pins, pn)| (p, pins, pn, finishes[&p.seq], false))
            .collect();
        for (p, pins) in pool_cont.soft_pin_waiters {
            prev_pool.push((p, pins, 0, finishes[&p.seq], true));
        }
        let ahead_refs: Vec<&(&ResourceTicket, BTreeSet<String>, usize, f64, bool)> =
            prev_pool.iter().collect();

        assert_eq!(
            counted_pool_backfill_clears_ahead(
                &ws,
                "big",
                big_pool,
                &elig_names,
                &free_at,
                &ahead_refs,
                &prev_refs,
                &starts,
                &finishes,
                now,
                now,
                1015.0,
                6,
                &BTreeSet::new(),
                &[],
                None,
            ),
            SharedSubsetSearch::BudgetExceeded,
            "real 4096-visit budget must return BudgetExceeded (not ExhaustedNone) on the 16-member instance"
        );
        assert_eq!(
            counted_pool_backfill_clears_ahead_with_budget(
                &ws,
                "big",
                big_pool,
                &elig_names,
                &free_at,
                &ahead_refs,
                &prev_refs,
                &starts,
                &finishes,
                now,
                now,
                1015.0,
                6,
                &BTreeSet::new(),
                &[],
                None,
                5010,
            ),
            SharedSubsetSearch::BudgetExceeded,
            "budget one visit short (5010) must still report BudgetExceeded"
        );
        assert_eq!(
            counted_pool_backfill_clears_ahead_with_budget(
                &ws,
                "big",
                big_pool,
                &elig_names,
                &free_at,
                &ahead_refs,
                &prev_refs,
                &starts,
                &finishes,
                now,
                now,
                1015.0,
                6,
                &BTreeSet::new(),
                &[],
                None,
                5011,
            ),
            SharedSubsetSearch::Found,
            "sufficient budget (5011) must prove a valid shared subset {{m02..m07}} exists on the exact same instance"
        );

        // 2b. Verify `compute_blocking_deadlines_core` handles `BudgetExceeded` conservatively:
        //     - W(t_big) stays `None` (NOT delayed to `t_fifo_all = Some(now + 615)` despite hitting 4096 visits),
        //     - W(u_after_t) stays `None` (no fabricated `#1326` projected finish `now + 1015` on `aux0`).
        let queued = vec![
            c_a.clone(),
            c_b.clone(),
            o_pin.clone(),
            t_big,
            u_after_t,
        ];
        let w = compute_blocking_deadlines_core(
            &ws,
            &held,
            &queued,
            &allocs,
            &BTreeMap::new(),
            &HashMap::new(),
            15,
            now,
        );
        assert_eq!(
            w[&13], None,
            "Review #6334 regression: BudgetExceeded must NOT push W(t) past a valid backfill at now, got w={w:?}"
        );
        assert_eq!(
            w[&14], None,
            "BudgetExceeded on t must NOT fabricate a #1326 projected-finish occupancy delaying W(u), got w={w:?}"
        );

        // 2c. Multi-pool check: `big` is evaluated FIRST (hits `BudgetExceeded`) while `zzpool`
        //     is evaluated SECOND and proves `cand_t = now` impossible (`ExhaustedNone`).
        //     `compute_blocking_deadlines_core` must NOT prematurely commit `cand_t = now` on
        //     `big`'s `BudgetExceeded`; W(t_multi) stays at `t_fifo_all = Some(now + 615.0)`!
        let c_zz = with_allow(
            q(15, &["gpu0", "zzpool:1"], Some(1000)),
            "zzpool",
            &["z0", "z1"],
        );
        let o_zz = q(16, &["z1"], Some(600));
        let t_multi = q(17, &["big:6", "zzpool:1"], Some(1000));
        let queued_multi = vec![c_a, c_b, o_pin, c_zz, o_zz, t_multi];
        let w_multi = compute_blocking_deadlines_core(
            &ws,
            &held,
            &queued_multi,
            &allocs,
            &BTreeMap::new(),
            &HashMap::new(),
            18,
            now,
        );
        assert_eq!(
            w_multi[&17],
            Some(now + 615.0),
            "when `big` hits BudgetExceeded first but `zzpool` proves cand_t=now ExhaustedNone, W(t) must stay at t_fifo_all = Some(now + 615.0)"
        );
    }
}
