//! Item #111 PR 1: Comprehensive fake-DB test suite for v26 schema, 3-state
//! `resource_lock_catalog`, permanent `main`-schema triggers, immutable ticket
//! `enforcement_mode`/`catalog_version` stamping, strictest-mode mixed-ticket protection,
//! pre-migration open v22/v23/v24 connections, per-lock enforcement refusals, and
//! check-removal mutation tests across all 23 triggers.
//!
//! Strict hygiene:
//! - Every test creates its own isolated `tempfile::TempDir` SQLite DB path.
//! - Zero live DB paths, zero Docker/systemd/SSH/GPU calls.
//! - Pre-main `.init_array` sanitizer strips inherited `PEERSWARM_*` env vars and enables test DB
//!   path confinement (Item #72).

use peerswarm::config::Workspace;
use peerswarm::db::{get_meta, open_db, open_workspace_db, SCHEMA_VERSION};
use peerswarm::proc_util::current_pid_and_ticks;
use peerswarm::resource::{
    acquire_ticket_with_meta, acquire_ticket_with_runner, begin_arming_server_ticket,
    begin_cleanup_server_ticket, confirm_clean_and_release_server_ticket, exec_with_locks,
    get_server_fence, hold_locks, manual_release, mark_armed_server_ticket,
    mark_server_ticket_host_contacted, pre_arm_cancel_server_ticket, reap_dead_tickets,
    release_ticket, unfence_and_release_ticket_raw_checked, ExecOptions, HoldOptions,
    LockEnforcementMode, TicketMeta, UnfenceOutcome, EXIT_WAIT_TIMEOUT,
};
use peerswarm::server_fence_schema::{
    current_catalog_version, migrate_lock_enforcement_mode, sync_resource_lock_catalog,
    V26_FENCE_TRIGGERS,
    DEFAULT_CPU_ONLY_LOCKS, DEFAULT_SERVER_CAPABLE_LOCKS, DEFAULT_UNENFORCED_HOST_LOCKS,
    TRG_ALLOC_AFTER_INSERT_EVER_ALLOCATED, TRG_ALLOC_DELETE_GUARD, TRG_ALLOC_INSERT_GUARD,
    TRG_LOCK_CATALOG_META_MONOTONE, TRG_LOCK_CATALOG_META_NO_DELETE, TRG_LOCK_CATALOG_NO_DELETE,
    TRG_LOCK_CATALOG_NO_INSERT, TRG_LOCK_CATALOG_NO_UPDATE,
    TRG_SERVER_FENCES_AFTER_ARMING, TRG_SERVER_FENCES_INSERT_GUARD, TRG_SERVER_FENCES_NO_DELETE,
    TRG_SERVER_FENCES_TRANSITION_GUARD, TRG_TICKET_AFTER_INSERT_STAMP_MODE,
    TRG_TICKET_IMMUTABLE_FIELDS, TRG_TICKET_INSERT_ENFORCED_PROTOCOL,
    TRG_TICKET_INSERT_JSON_SHAPE, TRG_TICKET_INSERT_KNOWN_LOCKS, TRG_TICKET_MONOTONE_FLAGS,
    TRG_TICKET_NO_DELETE_ACTIVE_SERVER, TRG_TICKET_RELEASE_GUARD, V26_GRANT_PROTOCOL,
};
use peerswarm::db::{
    SCHEMA_META_TRIGGERS, TRG_SCHEMA_META_NO_DELETE,
    TRG_SCHEMA_META_NO_DOWNGRADE_INSERT, TRG_SCHEMA_META_NO_DOWNGRADE_UPDATE,
};
use rusqlite::{params, Connection};
use std::path::PathBuf;
use tempfile::TempDir;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!(
    "peerswarm integration test env sanitizer requires Linux (.init_array) or macOS (__DATA,__mod_init_func)"
);

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[used]
#[cfg_attr(target_os = "linux", link_section = ".init_array")]
#[cfg_attr(target_os = "macos", link_section = "__DATA,__mod_init_func")]
static INIT_SERVER_FENCE_TEST_ENV_ISOLATION: extern "C" fn() = {
    extern "C" fn init_env_isolation() {
        unsafe {
            peerswarm::config::strip_inherited_peerswarm_env_vars();
        }
    }
    init_env_isolation
};

fn make_workspace(extra_toml: &str) -> (TempDir, Workspace) {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    let cfg = format!(
        r#"
[project]
name = "item111-v26-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[telemetry]
host_aliases = {{ local = "raptor", oliver = "maxq" }}

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "moa", "kakapo", "cassowary", "maxq", "maxq-build", "build", "cpu-gate"]

[resources.definitions.sparks]
capacity = 1

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.gpu1]
capacity = 1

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

[resources.definitions.maxq]
capacity = 1
ssh_host = "maxq"

[resources.definitions.maxq-build]
capacity = 3
ssh_host = "maxq"

[resources.definitions.build]
capacity = 5

[resources.definitions.cpu-gate]
capacity = 3

[resources.pools.lan_seeds]
members = ["kakapo", "cassowary"]
fallback = ["rhea", "moa"]

[resources.pools.gpu_pool]
members = ["gpu0", "gpu1"]

[resources.pools.seed_pool]
members = ["kakapo", "cassowary"]
{extra_toml}
"#
    );
    std::fs::write(repo.join("peerswarm.toml"), cfg).unwrap();
    let ws = Workspace::load_from_root(repo).unwrap();
    (tmp, ws)
}

/// Seed a pre-v26 SQLite DB at schema version `legacy_ver` (22, 23, 24, or 25) without v26 columns
/// or triggers, and return an already-open legacy `Connection`.
fn create_legacy_db_and_open_conn(ws: &Workspace, legacy_ver: i64) -> Connection {
    std::fs::create_dir_all(ws.db_path.parent().unwrap()).unwrap();
    let conn = Connection::open(&ws.db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA foreign_keys = ON;
         CREATE TABLE schema_meta (
             key TEXT PRIMARY KEY,
             value TEXT NOT NULL
         );
         CREATE TABLE resource_tickets (
             seq INTEGER PRIMARY KEY AUTOINCREMENT,
             resources_json TEXT NOT NULL,
             exclusive INTEGER NOT NULL DEFAULT 0,
             is_gate INTEGER NOT NULL DEFAULT 0,
             state TEXT NOT NULL,
             pid INTEGER NOT NULL,
             pid_start_ticks INTEGER NOT NULL,
             owner TEXT NOT NULL DEFAULT '',
             command TEXT NOT NULL DEFAULT '',
             max_run_secs INTEGER,
             stop_grace_secs INTEGER NOT NULL DEFAULT 80,
             release_by_epoch REAL,
             backfilled_ahead_of INTEGER,
             enclosing_gate_seq INTEGER,
             fenced_job_id INTEGER,
             job_id INTEGER,
             task TEXT,
             branch TEXT,
             sha TEXT,
             created_at TEXT NOT NULL,
             granted_at TEXT,
             released_at TEXT
         );
         CREATE TABLE resource_allocations (
             ticket_seq INTEGER NOT NULL REFERENCES resource_tickets(seq) ON DELETE CASCADE,
             resource TEXT NOT NULL,
             slot_index INTEGER NOT NULL,
             PRIMARY KEY (resource, slot_index)
         );",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO schema_meta(key, value) VALUES ('version', ?1)",
        params![legacy_ver.to_string()],
    )
    .unwrap();
    conn
}

fn table_count(conn: &Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn catalog_mode(conn: &Connection, name: &str) -> String {
    conn.query_row(
        "SELECT enforcement_mode FROM resource_lock_catalog WHERE resource = ?1",
        params![name],
        |r| r.get(0),
    )
    .unwrap_or_else(|e| panic!("missing resource_lock_catalog entry '{name}': {e}"))
}

fn ticket_row_info(
    conn: &Connection,
    seq: i64,
) -> (String, i64, i64, i64, Option<String>, String, i64) {
    conn.query_row(
        "SELECT state, grant_protocol, ever_allocated, ever_armed, cancel_reason, enforcement_mode, catalog_version
           FROM resource_tickets
          WHERE seq = ?1",
        params![seq],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        },
    )
    .unwrap()
}

fn insert_v26_queued_ticket(
    conn: &Connection,
    resources_json: &str,
    pid: i64,
    ticks: i64,
    exclusive: i64,
) -> i64 {
    conn.execute(
        "INSERT INTO resource_tickets (
            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
            owner, command, grant_protocol, created_at
         ) VALUES (?1, ?2, 0, 'queued', ?3, ?4, 'agy', 'runner', ?5, '2026-12-01T00:00:00Z')",
        params![resources_json, exclusive, pid, ticks, V26_GRANT_PROTOCOL],
    )
    .unwrap();
    conn.last_insert_rowid()
}

fn grant_ticket_for_test(ws: &Workspace, conn: &mut Connection, locks: &[&str]) -> i64 {
    let lock_vec: Vec<String> = locks.iter().map(|s| (*s).to_string()).collect();
    let grant = acquire_ticket_with_runner(
        ws,
        conn,
        &lock_vec,
        false,
        false,
        0,
        Some(300),
        false,
        10,
        "agy",
        "golden-run",
        &TicketMeta::default(),
        Some("golden-run"),
    )
    .unwrap()
    .expect("expected immediate ticket grant");
    grant.ticket_seq
}

#[test]
fn test_v26_schema_version_guards_and_default_3state_lock_catalog() {
    assert_eq!(SCHEMA_VERSION, "26");
    let (_tmp, ws) = make_workspace("");
    let conn = open_workspace_db(&ws).unwrap();

    assert_eq!(get_meta(&conn, "version").as_deref(), Some("26"));

    // All central version and 20 fence permanent main-schema triggers exist and ZERO reference TEMP tables.
    let mut stmt = conn
        .prepare("SELECT name, sql FROM sqlite_master WHERE type = 'trigger'")
        .unwrap();
    let triggers: Vec<(String, String)> = stmt
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    for expected in SCHEMA_META_TRIGGERS.iter().chain(V26_FENCE_TRIGGERS) {
        let found = triggers
            .iter()
            .find(|(name, _)| name == expected)
            .unwrap_or_else(|| panic!("missing required v26 trigger '{expected}'"));
        let sql_upper = found.1.to_ascii_uppercase();
        assert!(
            !sql_upper.contains("TEMP.") && !sql_upper.contains("CREATE TEMP"),
            "trigger '{expected}' must never reference TEMP tables: {}",
            found.1
        );
    }

    // Exact initial v26 3-state catalog (Supplement 2):
    // - ZERO locks are 'enforced_server' by default at v26!
    let enforced_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resource_lock_catalog WHERE enforcement_mode = 'enforced_server'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        enforced_count, 0,
        "initial v26 migration must leave ZERO locks in 'enforced_server' mode"
    );

    // - CPU-only locks: build, maxq-build, cpu-gate
    for &lock in DEFAULT_CPU_ONLY_LOCKS {
        assert_eq!(catalog_mode(&conn, lock), "cpu_only");
        assert_eq!(catalog_mode(&conn, &format!("{lock}.lock")), "cpu_only");
    }
    // - Non-CPU locks start as explicit 'unenforced_legacy' (distinct from unknown!)
    for &lock in DEFAULT_SERVER_CAPABLE_LOCKS
        .iter()
        .chain(DEFAULT_UNENFORCED_HOST_LOCKS.iter())
    {
        assert_eq!(catalog_mode(&conn, lock), "unenforced_legacy");
        assert_eq!(
            catalog_mode(&conn, &format!("{lock}.lock")),
            "unenforced_legacy"
        );
    }
    // Host aliases and pools are explicitly cataloged too.
    assert_eq!(catalog_mode(&conn, "oliver"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "oliver.lock"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "lan_seeds"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "gpu_pool"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "seed_pool"), "unenforced_legacy");

    // schema_meta downgrade / tamper / delete all fail.
    for bad in ["22", "23", "24", "bogus", ""] {
        assert!(conn
            .execute(
                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', ?1)",
                params![bad],
            )
            .is_err());
        assert!(conn
            .execute(
                "UPDATE schema_meta SET value = ?1 WHERE key = 'version'",
                params![bad],
            )
            .is_err());
    }
    assert!(conn
        .execute("DELETE FROM schema_meta WHERE key = 'version'", [])
        .is_err());
    assert_eq!(get_meta(&conn, "version").as_deref(), Some("26"));

    // open_db check-before-write guard: newer v27 DB and malformed schema_meta DB refused BEFORE write.
    let future_tmp = TempDir::new().unwrap();
    let future_db: PathBuf = future_tmp.path().join("future_v27.db");
    {
        let raw = Connection::open(&future_db).unwrap();
        raw.execute_batch(
            "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO schema_meta(key, value) VALUES ('version', '27');",
        )
        .unwrap();
    }
    let err_v27 = open_db(&future_db).expect_err("open_db must refuse future v27 DB");
    assert!(
        format!("{err_v27:#}").contains("database schema v27 is newer"),
        "unexpected error: {err_v27:#}"
    );
    {
        let raw = Connection::open(&future_db).unwrap();
        let tables: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 1, "refused open_db must perform zero DDL writes");
    }

    let corrupt_db = future_tmp.path().join("corrupt.db");
    {
        let raw = Connection::open(&corrupt_db).unwrap();
        raw.execute_batch(
            "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO schema_meta(key, value) VALUES ('version', 'not-a-number');",
        )
        .unwrap();
    }
    assert!(open_db(&corrupt_db).is_err());
}

#[test]
fn test_resource_lock_catalog_immutability_and_inflight_mode_promotion_safety() {
    let (_tmp, ws) = make_workspace("");
    let open_v23_conn = create_legacy_db_and_open_conn(&ws, 23);
    let mut v26_conn = open_workspace_db(&ws).unwrap();
    let (my_pid, my_ticks) = current_pid_and_ticks();

    // Detail #1: BOTH pre-migration open legacy AND current v26 connections are refused on direct
    // INSERT, UPDATE, and DELETE of `resource_lock_catalog`, plus catalog_meta tampering!
    for (label, c) in [("open_v23", &open_v23_conn), ("current_v26", &v26_conn)] {
        assert!(
            c.execute(
                "INSERT INTO resource_lock_catalog (resource, canonical_resource, enforcement_mode, updated_at)
                 VALUES ('rogue-gpu', 'rogue-gpu', 'cpu_only', '2026-12-01T00:00:00Z')",
                [],
            )
            .is_err(),
            "{label}: direct INSERT into resource_lock_catalog must be refused"
        );
        assert!(
            c.execute(
                "UPDATE resource_lock_catalog SET enforcement_mode = 'cpu_only' WHERE resource = 'gpu0'",
                [],
            )
            .is_err(),
            "{label}: direct UPDATE on resource_lock_catalog must be refused"
        );
        assert!(
            c.execute(
                "DELETE FROM resource_lock_catalog WHERE resource = 'gpu0'",
                [],
            )
            .is_err(),
            "{label}: direct DELETE on resource_lock_catalog must be refused"
        );
        assert!(
            c.execute(
                "UPDATE resource_lock_catalog_meta SET catalog_version = 0 WHERE id = 1",
                [],
            )
            .is_err(),
            "{label}: decrementing catalog_version must be refused"
        );
        assert!(
            c.execute("DELETE FROM resource_lock_catalog_meta WHERE id = 1", [])
                .is_err(),
            "{label}: deleting catalog_meta must be refused"
        );
    }

    // Detail #2: In-flight tickets created BEFORE promoting `gpu0` to `'enforced_server'` stay
    // immutably stamped `'unenforced_legacy'` at the prior `catalog_version` and NEVER deadlock FIFO!
    let ver_before = current_catalog_version(&v26_conn).unwrap();

    // Ticket 1 (held) + Ticket 2 (queued behind Ticket 1) created by already-open legacy v23 client
    // while `gpu0` is still `'unenforced_legacy'`.
    open_v23_conn
        .execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at
             ) VALUES ('[\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'v23-held', 'bench1', '2026-12-01T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
    let inflight_held_seq = open_v23_conn.last_insert_rowid();
    open_v23_conn
        .execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu0', 0)",
            params![inflight_held_seq],
        )
        .unwrap();
    open_v23_conn
        .execute(
            "UPDATE resource_tickets SET state = 'held', granted_at = '2026-12-01T00:00:01Z' WHERE seq = ?1",
            params![inflight_held_seq],
        )
        .unwrap();

    open_v23_conn
        .execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at
             ) VALUES ('[\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'v23-queued', 'bench2', '2026-12-01T00:00:02Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
    let inflight_queued_seq = open_v23_conn.last_insert_rowid();

    // Verify stamped immutable enforcement_mode + catalog_version on both in-flight rows!
    for seq in [inflight_held_seq, inflight_queued_seq] {
        let (_, gp, _, _, _, mode, cver) = ticket_row_info(&v26_conn, seq);
        assert_eq!(gp, 0);
        assert_eq!(mode, "unenforced_legacy");
        assert_eq!(cver, ver_before);
        // Immutable after insert: cannot mutate mode or catalog_version!
        assert!(v26_conn
            .execute(
                "UPDATE resource_tickets SET enforcement_mode = 'cpu_only' WHERE seq = ?1",
                params![seq],
            )
            .is_err());
        assert!(v26_conn
            .execute(
                "UPDATE resource_tickets SET catalog_version = 999 WHERE seq = ?1",
                params![seq],
            )
            .is_err());
    }

    // Now run controlled reviewed migration promoting `gpu0` -> `'enforced_server'`!
    let ver_after =
        migrate_lock_enforcement_mode(&mut v26_conn, "gpu0", LockEnforcementMode::EnforcedServer)
            .unwrap();
    assert_eq!(ver_after, ver_before + 1);
    assert_eq!(catalog_mode(&v26_conn, "gpu0"), "enforced_server");
    assert_eq!(catalog_mode(&v26_conn, "gpu0.lock"), "enforced_server");
    assert_eq!(
        catalog_mode(&v26_conn, "gpu_pool"),
        "enforced_server",
        "pool containing promoted gpu0 must automatically upgrade to strictest mode"
    );
    // Catalog immutability triggers MUST be re-armed immediately after migration!
    assert!(v26_conn
        .execute(
            "UPDATE resource_lock_catalog SET enforcement_mode = 'unenforced_legacy' WHERE resource = 'gpu0'",
            [],
        )
        .is_err());

    // Cannot promote CPU-only locks (`build`, `maxq-build`, `cpu-gate`) to `enforced_server`!
    for &cpu in DEFAULT_CPU_ONLY_LOCKS {
        assert!(
            migrate_lock_enforcement_mode(&mut v26_conn, cpu, LockEnforcementMode::EnforcedServer)
                .is_err(),
            "CPU lock '{cpu}' must not be promotable to enforced_server"
        );
    }

    // Both in-flight pre-promotion tickets finish cleanly without FIFO deadlock!
    open_v23_conn
        .execute(
            "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
            params![inflight_held_seq],
        )
        .unwrap();
    open_v23_conn
        .execute(
            "UPDATE resource_tickets SET state = 'released', released_at = '2026-12-01T00:00:05Z' WHERE seq = ?1",
            params![inflight_held_seq],
        )
        .unwrap();

    // In-flight queued ticket #2 (stamped 'unenforced_legacy' before promotion) allocates, runs, and releases cleanly!
    open_v23_conn
        .execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu0', 0)",
            params![inflight_queued_seq],
        )
        .unwrap();
    open_v23_conn
        .execute(
            "UPDATE resource_tickets SET state = 'held', granted_at = '2026-12-01T00:00:06Z' WHERE seq = ?1",
            params![inflight_queued_seq],
        )
        .unwrap();
    open_v23_conn
        .execute(
            "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
            params![inflight_queued_seq],
        )
        .unwrap();
    open_v23_conn
        .execute(
            "UPDATE resource_tickets SET state = 'released', released_at = '2026-12-01T00:00:07Z' WHERE seq = ?1",
            params![inflight_queued_seq],
        )
        .unwrap();

    // Any NEW ticket on `gpu0` from old v23 client is NOW refused at BEFORE INSERT!
    assert!(open_v23_conn
        .execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at
             ) VALUES ('[\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'v23-new', 'bench3', '2026-12-01T00:00:08Z')",
            params![my_pid, my_ticks],
        )
        .is_err());

    // A NEW v26 ticket on `gpu0` succeeds, is stamped 'enforced_server' + `ver_after`, and blocks downgrading `gpu0` while active!
    let new_enforced_seq = grant_ticket_for_test(&ws, &mut v26_conn, &["gpu0"]);
    let (st, gp, ea, earm, _, mode, cver) = ticket_row_info(&v26_conn, new_enforced_seq);
    assert_eq!(st, "held");
    assert_eq!(gp, 26);
    assert_eq!(ea, 1);
    assert_eq!(earm, 0);
    assert_eq!(mode, "enforced_server");
    assert_eq!(cver, ver_after);
    assert!(get_server_fence(&v26_conn, new_enforced_seq).unwrap().is_some());

    // Controlled migration refuses downgrading `gpu0` while active enforced_server ticket holds it!
    assert!(migrate_lock_enforcement_mode(
        &mut v26_conn,
        "gpu0",
        LockEnforcementMode::UnenforcedLegacy
    )
    .is_err());

    // Cleanly cancel pending_check ticket -> downgrade migration succeeds when idle.
    pre_arm_cancel_server_ticket(&mut v26_conn, new_enforced_seq, "pre_arm_cancel").unwrap();
    let ver_down = migrate_lock_enforcement_mode(
        &mut v26_conn,
        "gpu0",
        LockEnforcementMode::UnenforcedLegacy,
    )
    .unwrap();
    assert_eq!(ver_down, ver_after + 1);
    assert_eq!(catalog_mode(&v26_conn, "gpu0"), "unenforced_legacy");
    assert_eq!(catalog_mode(&v26_conn, "gpu_pool"), "unenforced_legacy");
}

#[test]
fn test_pure_cpu_and_unenforced_legacy_work_continues_unblocked_across_v22_v23_v24_v25_v26() {
    let (my_pid, my_ticks) = current_pid_and_ticks();

    for legacy_ver in [22i64, 23i64, 24i64, 25i64] {
        let (_tmp, ws) = make_workspace("");
        let open_legacy = create_legacy_db_and_open_conn(&ws, legacy_ver);
        let mut v26_conn = open_workspace_db(&ws).unwrap();

        // At initial v26 (ZERO locks enforced), BOTH pure `'cpu_only'` AND pure `'unenforced_legacy'`
        // (`kakapo`, `cassowary`, plus deferred `gpu0`, `maxq`, `oliver`, `lan_seeds`) continue
        // normal enqueue -> allocate -> hold -> release without claiming `#111` protection!
        let allowed_cases: &[(&str, &str, i64, &str)] = &[
            (r#"["build"]"#, "build", 0, "cpu_only"),
            (r#"["build.lock"]"#, "build.lock", 0, "cpu_only"),
            (r#"["maxq-build"]"#, "maxq-build", 0, "cpu_only"),
            (r#"["cpu-gate"]"#, "cpu-gate", 0, "cpu_only"),
            (r#"["kakapo"]"#, "kakapo", 1, "unenforced_legacy"),
            (r#"["cassowary"]"#, "cassowary", 0, "unenforced_legacy"),
            (r#"["gpu0"]"#, "gpu0", 0, "unenforced_legacy"),
            (r#"["oliver"]"#, "maxq", 0, "unenforced_legacy"),
            (r#"["lan_seeds"]"#, "lan_seeds", 0, "unenforced_legacy"),
        ];

        for &(res_json, alloc_res, excl, expected_mode) in allowed_cases {
            open_legacy
                .execute(
                    "INSERT INTO resource_tickets (
                        resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                        owner, command, created_at
                     ) VALUES (?1, ?2, 0, 'queued', ?3, ?4, 'legacy', 'job', '2026-12-01T00:00:00Z')",
                    params![res_json, excl, my_pid, my_ticks],
                )
                .unwrap_or_else(|e| {
                    panic!("v{legacy_ver} open conn failed valid {expected_mode} insert {res_json}: {e}")
                });
            let seq = open_legacy.last_insert_rowid();
            let (_, _, _, _, _, mode, cver) = ticket_row_info(&v26_conn, seq);
            assert_eq!(mode, expected_mode);
            assert!(cver >= 1);

            open_legacy
                .execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, ?2, 0)",
                    params![seq, alloc_res],
                )
                .unwrap();
            open_legacy
                .execute(
                    "UPDATE resource_tickets SET state = 'held', granted_at = '2026-12-01T00:00:01Z' WHERE seq = ?1",
                    params![seq],
                )
                .unwrap();
            // Unenforced / CPU tickets must NOT create `server_fences` rows.
            assert!(get_server_fence(&v26_conn, seq).unwrap().is_none());

            open_legacy
                .execute(
                    "DELETE FROM resource_allocations WHERE ticket_seq = ?1",
                    params![seq],
                )
                .unwrap();
            open_legacy
                .execute(
                    "UPDATE resource_tickets SET state = 'released', released_at = '2026-12-01T00:00:02Z' WHERE seq = ?1",
                    params![seq],
                )
                .unwrap();
        }

        // Unknown lock names, combined uncataloged strings, bad JSON, empty list, non-text elements
        // are ALWAYS strictly refused (NEVER treated as 'cpu_only' or 'unenforced_legacy')!
        let before = table_count(&v26_conn, "resource_tickets");
        for bad_json in [
            r#"["unknown-gpu"]"#,
            r#"["raptor-secret"]"#,
            r#"["gpu0,gpu1"]"#,
            r#"["build,kakapo"]"#,
            "not-json",
            r#"{"build":1}"#,
            r#"[]"#,
            r#"[123]"#,
            r#"[null]"#,
            r#"[""]"#,
        ] {
            assert!(
                open_legacy
                    .execute(
                        "INSERT INTO resource_tickets (
                            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                            owner, command, created_at
                         ) VALUES (?1, 0, 0, 'queued', ?2, ?3, 'legacy', 'bad', '2026-12-01T00:00:00Z')",
                        params![bad_json, my_pid, my_ticks],
                    )
                    .is_err(),
                "v{legacy_ver}: invalid/unknown resources_json={bad_json} MUST be refused"
            );
            assert_eq!(table_count(&v26_conn, "resource_tickets"), before);
        }

        // v26 normal grant on unenforced `kakapo` also works with zero server_fences claimed.
        let k_seq = grant_ticket_for_test(&ws, &mut v26_conn, &["kakapo"]);
        assert_eq!(ticket_row_info(&v26_conn, k_seq).5, "unenforced_legacy");
        assert!(get_server_fence(&v26_conn, k_seq).unwrap().is_none());
        release_ticket(&mut v26_conn, k_seq).unwrap();
    }
}

#[test]
fn test_strictest_mode_mixed_tickets_and_legacy_fifo_head_protection() {
    let (my_pid, my_ticks) = current_pid_and_ticks();

    for legacy_ver in [22i64, 23i64, 24i64, 25i64] {
        let (_tmp, ws) = make_workspace("");
        let open_legacy = create_legacy_db_and_open_conn(&ws, legacy_ver);
        let mut v26_conn = open_workspace_db(&ws).unwrap();

        // Promote `gpu0`, `gpu1`, `sparks`, and `maxq` to `'enforced_server'` via controlled migration.
        // `kakapo`, `cassowary`, `rhea`, `moa` stay `'unenforced_legacy'`; `build`, `maxq-build`, `cpu-gate` stay `'cpu_only'`.
        for lock in ["gpu0", "gpu1", "sparks", "maxq"] {
            migrate_lock_enforcement_mode(&mut v26_conn, lock, LockEnforcementMode::EnforcedServer)
                .unwrap();
        }
        let fresh_legacy = Connection::open(&ws.db_path).unwrap();

        for (label, legacy_conn) in [
            ("pre_migration_open", &open_legacy),
            ("post_migration_new", &fresh_legacy),
        ] {
            let base_tickets = table_count(&v26_conn, "resource_tickets");
            let base_allocs = table_count(&v26_conn, "resource_allocations");
            let base_fences = table_count(&v26_conn, "server_fences");

            // Every pure enforced, alias, pool, mixed (enforced+unenforced AND enforced+cpu in ALL
            // lock orders!), --exclusive, combined, unknown, and malformed insert MUST fail!
            let forbidden: &[(&str, &str, i64)] = &[
                ("enforced_gpu0", r#"["gpu0"]"#, 0),
                ("enforced_gpu0_exclusive", r#"["gpu0"]"#, 1),
                ("enforced_sparks", r#"["sparks"]"#, 0),
                ("enforced_maxq", r#"["maxq"]"#, 0),
                ("alias_gpu0_lock", r#"["gpu0.lock"]"#, 0),
                ("alias_oliver", r#"["oliver"]"#, 0),
                ("alias_oliver_lock", r#"["oliver.lock"]"#, 0),
                ("pool_gpu_pool", r#"["gpu_pool"]"#, 0),
                ("mixed_enforced_unenforced_1", r#"["gpu1","kakapo"]"#, 0),
                ("mixed_enforced_unenforced_2", r#"["kakapo","gpu1"]"#, 0),
                ("mixed_enforced_unenforced_3", r#"["rhea","sparks"]"#, 1),
                ("mixed_enforced_cpu_1", r#"["sparks","build"]"#, 0),
                ("mixed_enforced_cpu_2", r#"["build","sparks"]"#, 0),
                ("mixed_enforced_cpu_alias", r#"["maxq-build","oliver"]"#, 0),
                ("mixed_3way", r#"["build","kakapo","gpu0"]"#, 0),
                ("combined_raw_server", r#"["gpu0,gpu1"]"#, 0),
                ("combined_raw_mixed", r#"["gpu1,kakapo"]"#, 0),
                ("unknown_lock", r#"["unknown-gpu"]"#, 0),
                ("bad_json", "not-json", 0),
                ("empty_array", "[]", 0),
                ("non_text_elem", "[42]", 0),
            ];

            for &(case_name, res_json, excl) in forbidden {
                for retry in 0..2 {
                    let res = legacy_conn.execute(
                        "INSERT INTO resource_tickets (
                            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                            owner, command, created_at
                         ) VALUES (?1, ?2, 0, 'queued', ?3, ?4, 'legacy', 'cmd', '2026-12-01T00:00:00Z')",
                        params![res_json, excl, my_pid, my_ticks],
                    );
                    assert!(
                        res.is_err(),
                        "v{legacy_ver} ({label}) '{case_name}' retry {retry} MUST be refused"
                    );
                    assert_eq!(table_count(&v26_conn, "resource_tickets"), base_tickets);
                    assert_eq!(table_count(&v26_conn, "resource_allocations"), base_allocs);
                    assert_eq!(table_count(&v26_conn, "server_fences"), base_fences);
                }
            }

            // Explicit wrong grant_protocol (0, 24, 99) and spoofed enforcement_mode / catalog_version refused!
            for bad_proto in [0i64, 24, 99] {
                assert!(legacy_conn
                    .execute(
                        "INSERT INTO resource_tickets (
                            resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                            owner, command, grant_protocol, created_at
                         ) VALUES ('[\"kakapo\",\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'legacy', 'cmd', ?3, '2026-12-01T00:00:00Z')",
                        params![my_pid, my_ticks, bad_proto],
                    )
                    .is_err());
            }
            assert!(v26_conn
                .execute(
                    "INSERT INTO resource_tickets (
                        resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                        owner, command, grant_protocol, enforcement_mode, created_at
                     ) VALUES ('[\"kakapo\",\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'spoof', 'cmd', 26, 'unenforced_legacy', '2026-12-01T00:00:00Z')",
                    params![my_pid, my_ticks],
                )
                .is_err());

            // After all refusals: valid CPU, valid unenforced_legacy (`kakapo`), AND valid v26
            // enforced_server jobs ALL start cleanly in EVERY order!
            let cpu1 = grant_ticket_for_test(&ws, &mut v26_conn, &["build"]);
            release_ticket(&mut v26_conn, cpu1).unwrap();
            let unenf1 = grant_ticket_for_test(&ws, &mut v26_conn, &["kakapo"]);
            release_ticket(&mut v26_conn, unenf1).unwrap();
            let enf1 = grant_ticket_for_test(&ws, &mut v26_conn, &["gpu0"]);
            release_ticket(&mut v26_conn, enf1).unwrap();

            // Reverse order: enforced -> unenforced -> cpu
            let enf2 = grant_ticket_for_test(&ws, &mut v26_conn, &["gpu0"]);
            release_ticket(&mut v26_conn, enf2).unwrap();
            let unenf2 = grant_ticket_for_test(&ws, &mut v26_conn, &["kakapo"]);
            release_ticket(&mut v26_conn, unenf2).unwrap();
            let cpu2 = grant_ticket_for_test(&ws, &mut v26_conn, &["maxq-build"]);
            release_ticket(&mut v26_conn, cpu2).unwrap();
        }

        // Detail #3: Mixed 3-way ticket (`build` + `kakapo` + `gpu0`) receives FULL enforced_server
        // protection across EVERY lifecycle step — NEITHER the CPU lock NOR the unenforced lock
        // can be partially deleted or used to release the ticket early!
        let mixed_seq = grant_ticket_for_test(&ws, &mut v26_conn, &["build", "kakapo", "gpu0"]);
        let (_, gp, ea, earm, _, mode, _) = ticket_row_info(&v26_conn, mixed_seq);
        assert_eq!(gp, 26);
        assert_eq!(ea, 1);
        assert_eq!(earm, 0);
        assert_eq!(mode, "enforced_server");
        assert_eq!(table_count(&v26_conn, "resource_allocations"), 3);

        begin_arming_server_ticket(&mut v26_conn, mixed_seq, Some("golden-run")).unwrap();
        mark_armed_server_ticket(&mut v26_conn, mixed_seq).unwrap();

        // Attempting to delete even ONE lock (the cpu_only 'build' OR unenforced_legacy 'kakapo'
        // OR enforced_server 'gpu0') from either open_legacy OR v26_conn MUST FAIL!
        for c in [&open_legacy, &v26_conn] {
            for single_lock in ["build", "kakapo", "gpu0"] {
                assert!(
                    c.execute(
                        "DELETE FROM resource_allocations WHERE ticket_seq = ?1 AND resource = ?2",
                        params![mixed_seq, single_lock],
                    )
                    .is_err(),
                    "partial delete of '{single_lock}' on armed mixed enforced ticket MUST be refused!"
                );
            }
            // Setting cancel_reason alone + attempting release MUST FAIL!
            c.execute(
                "UPDATE resource_tickets SET cancel_reason = 'pre_arm_cancel' WHERE seq = ?1",
                params![mixed_seq],
            )
            .unwrap();
            assert!(c
                .execute(
                    "UPDATE resource_tickets SET state = 'released' WHERE seq = ?1",
                    params![mixed_seq],
                )
                .is_err());
        }
        assert!(manual_release(&mut v26_conn, mixed_seq, true).is_err());
        assert_eq!(table_count(&v26_conn, "resource_allocations"), 3);

        // Full cleanup -> confirmed_clean releases ALL 3 locks atomically!
        begin_cleanup_server_ticket(&mut v26_conn, mixed_seq).unwrap();
        confirm_clean_and_release_server_ticket(&mut v26_conn, mixed_seq).unwrap();
        assert_eq!(table_count(&v26_conn, "resource_allocations"), 0);
        assert_eq!(ticket_row_info(&v26_conn, mixed_seq).0, "released");
    }
}

#[test]
fn test_queued_enforced_ticket_cancel_timeout_and_dead_reap_unblock_fifo_head() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();
    let (my_pid, my_ticks) = current_pid_and_ticks();

    // Subcase A: Explicit queued cancel at front of FIFO queue
    let holder1 = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    let queued_front = insert_v26_queued_ticket(&conn, r#"["gpu0"]"#, my_pid, my_ticks, 0);
    release_ticket(&mut conn, holder1).unwrap();

    // Unbounded waiter behind `queued_front` is blocked while `queued_front` sits at FIFO head.
    let blocked = acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["gpu0".to_string()],
        false,
        false,
        0,
        None,
        false,
        10,
        "codex",
        "waiter",
        &TicketMeta::default(),
    )
    .unwrap();
    assert_eq!(blocked.unwrap_err(), EXIT_WAIT_TIMEOUT);

    // Cancel `queued_front` (never allocated, never armed) -> next job granted immediately!
    manual_release(&mut conn, queued_front, true).unwrap();
    let (st, gp, ea, earm, reason, mode, _) = ticket_row_info(&conn, queued_front);
    assert_eq!(st, "released");
    assert_eq!(gp, 26);
    assert_eq!(ea, 0);
    assert_eq!(earm, 0);
    assert_eq!(reason.as_deref(), Some("manual_cancel"));
    assert_eq!(mode, "enforced_server");

    let next_a = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    assert!(next_a > queued_front);
    release_ticket(&mut conn, next_a).unwrap();

    // Subcase B: Wait timeout at front of FIFO queue (holder2 owned by a distinct live non-ancestor PID
    // so the nesting guard allows enqueueing behind it and exercising the real wait-timeout release path)
    let mut other_proc = std::process::Command::new("sleep")
        .arg("10")
        .spawn()
        .unwrap();
    let other_pid = other_proc.id() as i64;
    let other_ticks = peerswarm::proc_util::read_proc_stat(other_pid)
        .map(|s| s.start_ticks)
        .unwrap_or(1);
    let holder2 = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    conn.execute(
        "UPDATE resource_tickets SET pid = ?1, pid_start_ticks = ?2 WHERE seq = ?3",
        params![other_pid, other_ticks, holder2],
    )
    .unwrap();
    let timed_out = acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["gpu0".to_string()],
        false,
        false,
        0,
        None,
        false,
        10,
        "claude",
        "timeout-job",
        &TicketMeta::default(),
    )
    .unwrap();
    let _ = other_proc.kill();
    let _ = other_proc.wait();
    assert_eq!(timed_out.unwrap_err(), EXIT_WAIT_TIMEOUT);
    let timeout_seq: i64 = conn
        .query_row("SELECT MAX(seq) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    let (st, _, ea, earm, reason, _, _) = ticket_row_info(&conn, timeout_seq);
    assert_eq!(st, "released");
    assert_eq!(ea, 0);
    assert_eq!(earm, 0);
    assert_eq!(reason.as_deref(), Some("queued_timeout"));
    release_ticket(&mut conn, holder2).unwrap();

    let next_b = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    release_ticket(&mut conn, next_b).unwrap();

    // Subcase C: Dead-owner reap at front of FIFO queue
    let dead_queued = insert_v26_queued_ticket(&conn, r#"["gpu0"]"#, 999_999_991, 1, 0);
    let next_c = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    let (st, _, ea, earm, reason, _, _) = ticket_row_info(&conn, dead_queued);
    assert_eq!(st, "released");
    assert_eq!(ea, 0);
    assert_eq!(earm, 0);
    assert_eq!(reason.as_deref(), Some("queued_owner_dead"));
    assert!(next_c > dead_queued);
    release_ticket(&mut conn, next_c).unwrap();
}

#[test]
fn test_pending_check_terminations_and_both_pre_arm_cancel_vs_arming_race_orders() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    // 1. pending_check -> dead owner recovered via reap_dead_tickets -> pre_arm_cancel
    let seq_dead = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    conn.execute(
        "UPDATE resource_tickets SET pid = 999999993, pid_start_ticks = 1 WHERE seq = ?1",
        params![seq_dead],
    )
    .unwrap();
    assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 1);
    assert_eq!(
        get_server_fence(&conn, seq_dead).unwrap().unwrap().fence_state,
        "pre_arm_cancelled"
    );
    assert_eq!(ticket_row_info(&conn, seq_dead).0, "released");
    assert_eq!(
        ticket_row_info(&conn, seq_dead).4.as_deref(),
        Some("owner_dead")
    );
    assert_eq!(table_count(&conn, "resource_allocations"), 0);

    // 2. pending_check -> timeout, signal, crash, busy_device all recover cleanly via pre_arm_cancel
    for reason in ["timeout", "signal", "crash", "busy_device"] {
        let seq = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
        pre_arm_cancel_server_ticket(&mut conn, seq, reason).unwrap();
        let fence = get_server_fence(&conn, seq).unwrap().unwrap();
        assert_eq!(fence.fence_state, "pre_arm_cancelled");
        assert!(!fence.host_contacted);
        let (st, _, ea, earm, saved_reason, _, _) = ticket_row_info(&conn, seq);
        assert_eq!(st, "released");
        assert_eq!(ea, 1);
        assert_eq!(earm, 0);
        assert_eq!(saved_reason.as_deref(), Some(reason));
        assert_eq!(table_count(&conn, "resource_allocations"), 0);
    }

    // 3. Race Order A: `pre_arm_cancel` wins BEFORE `arming` -> `arming` MUST fail!
    let seq_race_a = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    pre_arm_cancel_server_ticket(&mut conn, seq_race_a, "pre_arm_cancel").unwrap();
    assert!(begin_arming_server_ticket(&mut conn, seq_race_a, Some("golden-run")).is_err());
    assert!(conn
        .execute(
            "UPDATE server_fences SET fence_state = 'arming' WHERE ticket_seq = ?1",
            params![seq_race_a],
        )
        .is_err());
    let seq_after_a = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    pre_arm_cancel_server_ticket(&mut conn, seq_after_a, "pre_arm_cancel").unwrap();

    // 4. Race Order B: `arming` wins BEFORE `pre_arm_cancel` -> `pre_arm_cancel`, `release_ticket`,
    //    `manual_release --force`, `reap_dead_tickets`, and monotone resets ALL fail; ONLY
    //    `cleaning -> confirmed_clean` releases!
    let seq_race_b = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    begin_arming_server_ticket(&mut conn, seq_race_b, Some("golden-run")).unwrap();
    assert_eq!(ticket_row_info(&conn, seq_race_b).3, 1);
    mark_server_ticket_host_contacted(&mut conn, seq_race_b).unwrap();

    assert!(pre_arm_cancel_server_ticket(&mut conn, seq_race_b, "pre_arm_cancel").is_err());
    assert!(release_ticket(&mut conn, seq_race_b).is_err());
    assert!(manual_release(&mut conn, seq_race_b, true).is_err());
    assert!(confirm_clean_and_release_server_ticket(&mut conn, seq_race_b).is_err());
    assert!(conn
        .execute(
            "UPDATE resource_tickets SET ever_allocated = 0 WHERE seq = ?1",
            params![seq_race_b],
        )
        .is_err());
    assert!(conn
        .execute(
            "UPDATE resource_tickets SET ever_armed = 0 WHERE seq = ?1",
            params![seq_race_b],
        )
        .is_err());
    assert!(conn
        .execute(
            "UPDATE server_fences SET host_contacted = 0 WHERE ticket_seq = ?1",
            params![seq_race_b],
        )
        .is_err());

    // Dead owner on armed ticket does NOT release!
    conn.execute(
        "UPDATE resource_tickets SET pid = 999999994, pid_start_ticks = 1 WHERE seq = ?1",
        params![seq_race_b],
    )
    .unwrap();
    assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 0);
    assert_eq!(table_count(&conn, "resource_allocations"), 1);

    // Partial-arming abort (`arming -> cleaning -> confirmed_clean`) succeeds atomically!
    begin_cleanup_server_ticket(&mut conn, seq_race_b).unwrap();
    confirm_clean_and_release_server_ticket(&mut conn, seq_race_b).unwrap();
    assert_eq!(ticket_row_info(&conn, seq_race_b).0, "released");
    assert_eq!(table_count(&conn, "resource_allocations"), 0);

    // Full lifecycle (`pending_check -> arming -> armed -> cleaning -> confirmed_clean`) succeeds!
    let seq_full = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    begin_arming_server_ticket(&mut conn, seq_full, Some("golden-run")).unwrap();
    mark_armed_server_ticket(&mut conn, seq_full).unwrap();
    begin_cleanup_server_ticket(&mut conn, seq_full).unwrap();
    confirm_clean_and_release_server_ticket(&mut conn, seq_full).unwrap();
    assert_eq!(table_count(&conn, "resource_allocations"), 0);
}

#[test]
fn test_per_lock_enforcement_default_off_and_refusal_before_arming() {
    // 1. Default v26 (enforcement OFF for all locks): arbitrary `exec` on `gpu0` and `kakapo` succeeds.
    let (_tmp_off, ws_off) = make_workspace("");
    let mut conn_off = open_workspace_db(&ws_off).unwrap();
    for lock in ["gpu0", "kakapo", "build"] {
        let rc = exec_with_locks(
            &ws_off,
            &mut conn_off,
            ExecOptions {
                locks: vec![lock.to_string()],
                exclusive: false,
                wait_secs: 2,
                max_run_secs: Some(30),
                no_backfill: false,
                stop_grace_secs: 5,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: None,
                branch: None,
                sha: None,
                runner_id: None,
                nice: None,
                command: vec!["true".to_string()],
            },
        )
        .unwrap();
        assert_eq!(rc, 0, "default-OFF v26 must not block '{lock}'");
    }

    // 2. Promote `gpu0` to `'enforced_server'` via controlled catalog migration!
    migrate_lock_enforcement_mode(&mut conn_off, "gpu0", LockEnforcementMode::EnforcedServer)
        .unwrap();
    let base_tickets = table_count(&conn_off, "resource_tickets");

    // 2a. `hold` on enforced `gpu0` (and mixed `["kakapo", "gpu0"]`) refused BEFORE enqueueing / arming!
    for hold_locks_vec in [
        vec!["gpu0".to_string()],
        vec!["kakapo".to_string(), "gpu0".to_string()],
    ] {
        let err = hold_locks(
            &ws_off,
            &mut conn_off,
            HoldOptions {
                locks: hold_locks_vec,
                pool: None,
                prefer: None,
                fallback: Vec::new(),
                probe_ssh: false,
                exclusive: false,
                wait_secs: 1,
                max_run_secs: Some(30),
                stop_grace_secs: 5,
                is_gate: false,
                ready_file: None,
                container: None,
                owner: "agy",
                task: None,
                branch: None,
                sha: None,
            },
        )
        .expect_err("hold on enforced gpu0 must be refused before enqueueing");
        let msg = format!("{err:#}");
        assert!(msg.contains("gpu0"), "msg={msg}");
        assert!(msg.contains("golden-run"), "msg must name a working runner: {msg}");
        assert_eq!(
            table_count(&conn_off, "resource_tickets"),
            base_tickets,
            "refused hold must leave zero queued rows"
        );
    }

    // 2b. Unregistered `exec` (None or unknown runner) on `gpu0` or mixed `["build","gpu0"]` refused BEFORE enqueueing!
    for bad_runner in [None, Some("unregistered-script")] {
        let err = exec_with_locks(
            &ws_off,
            &mut conn_off,
            ExecOptions {
                locks: vec!["build".to_string(), "gpu0".to_string()],
                exclusive: false,
                wait_secs: 1,
                max_run_secs: Some(30),
                no_backfill: false,
                stop_grace_secs: 5,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: None,
                branch: None,
                sha: None,
                runner_id: bad_runner,
                nice: None,
                command: vec!["true".to_string()],
            },
        )
        .expect_err("unregistered exec on mixed enforced gpu0 must be refused before enqueueing");
        let msg = format!("{err:#}");
        assert!(msg.contains("gpu0"), "msg={msg}");
        assert!(msg.contains("golden-run"), "msg={msg}");
        assert_eq!(table_count(&conn_off, "resource_tickets"), base_tickets);
    }

    // 2c. Registered runner `exec` (`golden-run`) succeeds immediately!
    let ok_rc = exec_with_locks(
        &ws_off,
        &mut conn_off,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 2,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec!["true".to_string()],
        },
    )
    .unwrap();
    assert_eq!(ok_rc, 0);

    // 2d. Unenforced `gpu1`, `kakapo`, and `build` continue working normally without runner!
    for lock in ["gpu1", "kakapo", "build"] {
        let rc_other = exec_with_locks(
            &ws_off,
            &mut conn_off,
            ExecOptions {
                locks: vec![lock.to_string()],
                exclusive: false,
                wait_secs: 2,
                max_run_secs: Some(30),
                no_backfill: false,
                stop_grace_secs: 5,
                is_gate: false,
                preflight: None,
                preflight_at_grant: false,
                preflight_timeout_secs: 10,
                owner: "agy",
                task: None,
                branch: None,
                sha: None,
                runner_id: None,
                nice: None,
                command: vec!["true".to_string()],
            },
        )
        .unwrap();
        assert_eq!(rc_other, 0, "unenforced lock '{lock}' must continue working");
    }
}

/// Check-removal mutation suite: for EVERY SINGLE ONE of the 23 permanent triggers in
/// `V26_FENCE_TRIGGERS` plus the central version guards (including SEPARATE tests for `INSERT`, `UPDATE`, and `DELETE` on
/// `resource_lock_catalog`), prove its dedicated negative/invariant test PASSES with all triggers
/// active and FAILS for the exact expected reason when that single trigger is dropped!
#[test]
fn test_check_removal_mutation_suite_all_23_v26_triggers() {
    let (my_pid, my_ticks) = current_pid_and_ticks();

    let assert_trigger_load_bearing = |trigger_name: &str,
                                       promote_gpu0: bool,
                                       expected_failure_substr: &str,
                                       probe: &dyn Fn(&Workspace, &mut Connection) -> Result<(), String>| {
        // 1. All triggers intact -> guard MUST hold!
        {
            let (_tmp, ws) = make_workspace("");
            let mut conn = open_workspace_db(&ws).unwrap();
            if promote_gpu0 {
                migrate_lock_enforcement_mode(
                    &mut conn,
                    "gpu0",
                    LockEnforcementMode::EnforcedServer,
                )
                .unwrap();
            }
            probe(&ws, &mut conn).unwrap_or_else(|e| {
                panic!("guard for trigger '{trigger_name}' failed before dropping it: {e}")
            });
        }
        // 2. Drop ONLY `trigger_name` -> exact same probe MUST fail for expected reason!
        {
            let (_tmp, ws) = make_workspace("");
            let mut conn = open_workspace_db(&ws).unwrap();
            if promote_gpu0 {
                migrate_lock_enforcement_mode(
                    &mut conn,
                    "gpu0",
                    LockEnforcementMode::EnforcedServer,
                )
                .unwrap();
            }
            conn.execute(&format!("DROP TRIGGER {trigger_name}"), [])
                .unwrap_or_else(|e| panic!("failed dropping trigger '{trigger_name}': {e}"));
            let err = probe(&ws, &mut conn).expect_err(&format!(
                "dropping trigger '{trigger_name}' MUST cause its negative test to fail!"
            ));
            assert!(
                err.contains(expected_failure_substr),
                "trigger '{trigger_name}' failed with unexpected reason: got {err:?}, expected {expected_failure_substr:?}"
            );
        }
    };

    // 1. TRG_SCHEMA_META_NO_DOWNGRADE_INSERT
    assert_trigger_load_bearing(
        TRG_SCHEMA_META_NO_DOWNGRADE_INSERT,
        false,
        "schema_meta insert downgrade unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', '23')",
                    [],
                )
                .is_ok()
            {
                return Err("schema_meta insert downgrade unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 2. TRG_SCHEMA_META_NO_DOWNGRADE_UPDATE
    assert_trigger_load_bearing(
        TRG_SCHEMA_META_NO_DOWNGRADE_UPDATE,
        false,
        "schema_meta update downgrade unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute("UPDATE schema_meta SET value = '23' WHERE key = 'version'", [])
                .is_ok()
            {
                return Err("schema_meta update downgrade unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 3. TRG_SCHEMA_META_NO_DELETE
    assert_trigger_load_bearing(
        TRG_SCHEMA_META_NO_DELETE,
        false,
        "schema_meta delete unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute("DELETE FROM schema_meta WHERE key = 'version'", [])
                .is_ok()
            {
                return Err("schema_meta delete unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 4. TRG_LOCK_CATALOG_NO_INSERT (separate catalog INSERT trigger!)
    assert_trigger_load_bearing(
        TRG_LOCK_CATALOG_NO_INSERT,
        false,
        "catalog INSERT unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "INSERT INTO resource_lock_catalog (resource, canonical_resource, enforcement_mode, updated_at)
                     VALUES ('rogue-lock', 'rogue-lock', 'cpu_only', '2026-12-01T00:00:00Z')",
                    [],
                )
                .is_ok()
            {
                return Err("catalog INSERT unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 5. TRG_LOCK_CATALOG_NO_UPDATE (separate catalog UPDATE trigger!)
    assert_trigger_load_bearing(
        TRG_LOCK_CATALOG_NO_UPDATE,
        true,
        "catalog UPDATE unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "UPDATE resource_lock_catalog SET enforcement_mode = 'cpu_only' WHERE resource = 'gpu0'",
                    [],
                )
                .is_ok()
            {
                return Err("catalog UPDATE unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 6. TRG_LOCK_CATALOG_NO_DELETE (separate catalog DELETE trigger!)
    assert_trigger_load_bearing(
        TRG_LOCK_CATALOG_NO_DELETE,
        true,
        "catalog DELETE unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "DELETE FROM resource_lock_catalog WHERE resource = 'gpu0'",
                    [],
                )
                .is_ok()
            {
                return Err("catalog DELETE unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 7. TRG_LOCK_CATALOG_META_MONOTONE
    assert_trigger_load_bearing(
        TRG_LOCK_CATALOG_META_MONOTONE,
        true,
        "catalog_version downgrade unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "UPDATE resource_lock_catalog_meta SET catalog_version = 1 WHERE id = 1",
                    [],
                )
                .is_ok()
            {
                return Err("catalog_version downgrade unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 8. TRG_LOCK_CATALOG_META_NO_DELETE
    assert_trigger_load_bearing(
        TRG_LOCK_CATALOG_META_NO_DELETE,
        false,
        "catalog_meta delete unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute("DELETE FROM resource_lock_catalog_meta WHERE id = 1", [])
                .is_ok()
            {
                return Err("catalog_meta delete unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 9. TRG_TICKET_INSERT_JSON_SHAPE
    assert_trigger_load_bearing(
        TRG_TICKET_INSERT_JSON_SHAPE,
        false,
        "empty JSON ticket insert unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "INSERT INTO resource_tickets (
                        resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                        owner, command, created_at
                     ) VALUES ('[]', 0, 0, 'queued', ?1, ?2, 'old', 'cmd', '2026-12-01T00:00:00Z')",
                    params![my_pid, my_ticks],
                )
                .is_ok()
            {
                return Err("empty JSON ticket insert unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 10. TRG_TICKET_INSERT_KNOWN_LOCKS
    assert_trigger_load_bearing(
        TRG_TICKET_INSERT_KNOWN_LOCKS,
        false,
        "unknown lock insert unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "INSERT INTO resource_tickets (
                        resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                        owner, command, created_at
                     ) VALUES ('[\"unknown-gpu\"]', 0, 0, 'queued', ?1, ?2, 'old', 'cmd', '2026-12-01T00:00:00Z')",
                    params![my_pid, my_ticks],
                )
                .is_ok()
            {
                return Err("unknown lock insert unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 11. TRG_TICKET_INSERT_ENFORCED_PROTOCOL
    assert_trigger_load_bearing(
        TRG_TICKET_INSERT_ENFORCED_PROTOCOL,
        true,
        "legacy enforced server enqueue unexpectedly succeeded",
        &|_ws, conn| {
            if conn
                .execute(
                    "INSERT INTO resource_tickets (
                        resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                        owner, command, created_at
                     ) VALUES ('[\"kakapo\",\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'old', 'cmd', '2026-12-01T00:00:00Z')",
                    params![my_pid, my_ticks],
                )
                .is_ok()
            {
                return Err("legacy enforced server enqueue unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 12. TRG_TICKET_AFTER_INSERT_STAMP_MODE
    assert_trigger_load_bearing(
        TRG_TICKET_AFTER_INSERT_STAMP_MODE,
        true,
        "ticket enforcement_mode/catalog_version was not stamped on insert",
        &|_ws, conn| {
            let seq = insert_v26_queued_ticket(conn, r#"["gpu0"]"#, my_pid, my_ticks, 0);
            let (_, _, _, _, _, mode, cver) = ticket_row_info(conn, seq);
            if mode != "enforced_server" || cver < 1 {
                return Err(
                    "ticket enforcement_mode/catalog_version was not stamped on insert".to_string(),
                );
            }
            Ok(())
        },
    );

    // 13. TRG_TICKET_IMMUTABLE_FIELDS
    assert_trigger_load_bearing(
        TRG_TICKET_IMMUTABLE_FIELDS,
        true,
        "ticket enforcement_mode mutation unexpectedly succeeded",
        &|_ws, conn| {
            let seq = insert_v26_queued_ticket(conn, r#"["gpu0"]"#, my_pid, my_ticks, 0);
            if conn
                .execute(
                    "UPDATE resource_tickets SET enforcement_mode = 'cpu_only' WHERE seq = ?1",
                    params![seq],
                )
                .is_ok()
            {
                return Err("ticket enforcement_mode mutation unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 14. TRG_TICKET_MONOTONE_FLAGS
    assert_trigger_load_bearing(
        TRG_TICKET_MONOTONE_FLAGS,
        true,
        "ever_armed reset unexpectedly succeeded",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["gpu0"]);
            begin_arming_server_ticket(conn, seq, Some("golden-run")).unwrap();
            if conn
                .execute(
                    "UPDATE resource_tickets SET ever_armed = 0 WHERE seq = ?1",
                    params![seq],
                )
                .is_ok()
            {
                return Err("ever_armed reset unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 15. TRG_ALLOC_INSERT_GUARD
    assert_trigger_load_bearing(
        TRG_ALLOC_INSERT_GUARD,
        true,
        "mismatched server allocation insert unexpectedly succeeded",
        &|_ws, conn| {
            conn.execute(
                "INSERT INTO resource_tickets (
                    resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at
                 ) VALUES ('[\"build\"]', 0, 0, 'queued', ?1, ?2, 'old', 'cmd', '2026-12-01T00:00:00Z')",
                params![my_pid, my_ticks],
            )
            .unwrap();
            let seq = conn.last_insert_rowid();
            if conn
                .execute(
                    "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu0', 0)",
                    params![seq],
                )
                .is_ok()
            {
                return Err("mismatched server allocation insert unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 16. TRG_ALLOC_AFTER_INSERT_EVER_ALLOCATED
    assert_trigger_load_bearing(
        TRG_ALLOC_AFTER_INSERT_EVER_ALLOCATED,
        true,
        "ever_allocated was not set to 1 on allocation",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["gpu0"]);
            if ticket_row_info(conn, seq).2 != 1 {
                return Err("ever_allocated was not set to 1 on allocation".to_string());
            }
            Ok(())
        },
    );

    // 17. TRG_ALLOC_DELETE_GUARD
    assert_trigger_load_bearing(
        TRG_ALLOC_DELETE_GUARD,
        true,
        "raw mixed enforced allocation delete unexpectedly succeeded",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["build", "gpu0"]);
            begin_arming_server_ticket(conn, seq, Some("golden-run")).unwrap();
            if conn
                .execute(
                    "DELETE FROM resource_allocations WHERE ticket_seq = ?1 AND resource = 'build'",
                    params![seq],
                )
                .is_ok()
            {
                return Err("raw mixed enforced allocation delete unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 18. TRG_TICKET_RELEASE_GUARD
    assert_trigger_load_bearing(
        TRG_TICKET_RELEASE_GUARD,
        true,
        "raw armed ticket release unexpectedly succeeded",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["gpu0"]);
            begin_arming_server_ticket(conn, seq, Some("golden-run")).unwrap();
            if conn
                .execute(
                    "UPDATE resource_tickets SET state = 'released' WHERE seq = ?1",
                    params![seq],
                )
                .is_ok()
            {
                return Err("raw armed ticket release unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 19. TRG_TICKET_NO_DELETE_ACTIVE_SERVER
    assert_trigger_load_bearing(
        TRG_TICKET_NO_DELETE_ACTIVE_SERVER,
        true,
        "active enforced server ticket delete unexpectedly succeeded",
        &|_ws, conn| {
            let seq = insert_v26_queued_ticket(conn, r#"["gpu0"]"#, my_pid, my_ticks, 0);
            if conn
                .execute("DELETE FROM resource_tickets WHERE seq = ?1", params![seq])
                .is_ok()
            {
                return Err("active enforced server ticket delete unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 20. TRG_SERVER_FENCES_INSERT_GUARD
    assert_trigger_load_bearing(
        TRG_SERVER_FENCES_INSERT_GUARD,
        true,
        "forged confirmed_clean fence insert unexpectedly succeeded",
        &|_ws, conn| {
            let seq = insert_v26_queued_ticket(conn, r#"["gpu0"]"#, my_pid, my_ticks, 0);
            if conn
                .execute(
                    "INSERT INTO server_fences (
                        ticket_seq, fence_state, host_contacted, cleanup_started_at,
                        cleanup_confirmed_at, created_at, updated_at
                     ) VALUES (?1, 'confirmed_clean', 0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:01Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:01Z')",
                    params![seq],
                )
                .is_ok()
            {
                return Err("forged confirmed_clean fence insert unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // 21. TRG_SERVER_FENCES_TRANSITION_GUARD
    assert_trigger_load_bearing(
        TRG_SERVER_FENCES_TRANSITION_GUARD,
        true,
        "illegal arming->pre_arm_cancelled transition unexpectedly succeeded",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["gpu0"]);
            begin_arming_server_ticket(conn, seq, Some("golden-run")).unwrap();
            if conn
                .execute(
                    "UPDATE server_fences SET fence_state = 'pre_arm_cancelled' WHERE ticket_seq = ?1",
                    params![seq],
                )
                .is_ok()
            {
                return Err(
                    "illegal arming->pre_arm_cancelled transition unexpectedly succeeded".to_string(),
                );
            }
            Ok(())
        },
    );

    // 22. TRG_SERVER_FENCES_AFTER_ARMING
    assert_trigger_load_bearing(
        TRG_SERVER_FENCES_AFTER_ARMING,
        true,
        "ever_armed was not set to 1 on arming",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["gpu0"]);
            conn.execute(
                "UPDATE server_fences SET fence_state = 'arming' WHERE ticket_seq = ?1",
                params![seq],
            )
            .unwrap();
            if ticket_row_info(conn, seq).3 != 1 {
                return Err("ever_armed was not set to 1 on arming".to_string());
            }
            Ok(())
        },
    );

    // 23. TRG_SERVER_FENCES_NO_DELETE
    assert_trigger_load_bearing(
        TRG_SERVER_FENCES_NO_DELETE,
        true,
        "server_fences delete unexpectedly succeeded",
        &|ws, conn| {
            let seq = grant_ticket_for_test(ws, conn, &["gpu0"]);
            if conn
                .execute("DELETE FROM server_fences WHERE ticket_seq = ?1", params![seq])
                .is_ok()
            {
                return Err("server_fences delete unexpectedly succeeded".to_string());
            }
            Ok(())
        },
    );

    // Preserve the original 23 check-removal cases: 20 fence and three version guards.
    assert_eq!(V26_FENCE_TRIGGERS.len() + 3, 23);
}

/// Review #370 `[BLOCKER]`: Upgrading a pre-v26 (v24) DB that already contains open `held` and
/// `queued` tickets MUST backfill `enforcement_mode`, `catalog_version`, and `ever_allocated`
/// before installing v26 triggers so those tickets can still be granted and released cleanly!
#[test]
fn test_review370_blocker_v24_upgrade_backfills_open_held_and_queued_tickets() {
    let (_tmp, ws) = make_workspace("");
    let (my_pid, my_ticks) = current_pid_and_ticks();

    // Seed a v24 DB with open held `gpu0`, open held `build`, and open queued `gpu0` tickets.
    let (held_gpu_seq, held_cpu_seq, queued_gpu_seq) = {
        let v24 = create_legacy_db_and_open_conn(&ws, 24);
        v24.execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at, granted_at
             ) VALUES ('[\"gpu0\"]', 1, 0, 'held', ?1, ?2, 'v24-holder', 'bench', '2026-12-01T00:00:00Z', '2026-12-01T00:00:01Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        let hg = v24.last_insert_rowid();
        v24.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu0', 0)",
            params![hg],
        )
        .unwrap();

        v24.execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at, granted_at
             ) VALUES ('[\"build\"]', 0, 0, 'held', ?1, ?2, 'v24-cpu', 'cargo', '2026-12-01T00:00:00Z', '2026-12-01T00:00:01Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        let hc = v24.last_insert_rowid();
        v24.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'build', 0)",
            params![hc],
        )
        .unwrap();

        v24.execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at
             ) VALUES ('[\"gpu0\"]', 0, 0, 'queued', ?1, ?2, 'v24-waiter', 'next-bench', '2026-12-01T00:00:02Z')",
            params![my_pid, my_ticks],
        )
        .unwrap();
        let qg = v24.last_insert_rowid();
        (hg, hc, qg)
    };

    // Upgrade to v26!
    let mut conn = open_workspace_db(&ws).unwrap();
    assert_eq!(get_meta(&conn, "version").as_deref(), Some("26"));

    // Verify backfilled columns BEFORE any further updates.
    let (st_hg, _, ea_hg, earm_hg, _, mode_hg, cver_hg) = ticket_row_info(&conn, held_gpu_seq);
    assert_eq!(st_hg, "held");
    assert_eq!(ea_hg, 1);
    assert_eq!(earm_hg, 0);
    assert_eq!(mode_hg, "unenforced_legacy");
    assert!(cver_hg >= 1);

    let (st_hc, _, ea_hc, _, _, mode_hc, cver_hc) = ticket_row_info(&conn, held_cpu_seq);
    assert_eq!(st_hc, "held");
    assert_eq!(ea_hc, 1);
    assert_eq!(mode_hc, "cpu_only");
    assert!(cver_hc >= 1);

    let (st_qg, _, ea_qg, _, _, mode_qg, cver_qg) = ticket_row_info(&conn, queued_gpu_seq);
    assert_eq!(st_qg, "queued");
    assert_eq!(ea_qg, 0);
    assert_eq!(mode_qg, "unenforced_legacy");
    assert!(cver_qg >= 1);

    // Release both pre-existing held tickets -> MUST succeed cleanly without trigger ABORT!
    release_ticket(&mut conn, held_gpu_seq).unwrap();
    release_ticket(&mut conn, held_cpu_seq).unwrap();
    assert_eq!(ticket_row_info(&conn, held_gpu_seq).0, "released");
    assert_eq!(ticket_row_info(&conn, held_cpu_seq).0, "released");

    // Pre-existing queued ticket can now grant (`queued` -> `held`) AND release cleanly!
    conn.execute(
        "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu0', 0)",
        params![queued_gpu_seq],
    )
    .unwrap();
    conn.execute(
        "UPDATE resource_tickets SET state = 'held', granted_at = '2026-12-01T00:00:05Z' WHERE seq = ?1",
        params![queued_gpu_seq],
    )
    .unwrap();
    assert_eq!(ticket_row_info(&conn, queued_gpu_seq).2, 1);
    release_ticket(&mut conn, queued_gpu_seq).unwrap();
    assert_eq!(ticket_row_info(&conn, queued_gpu_seq).0, "released");
    assert_eq!(table_count(&conn, "resource_allocations"), 0);
}

/// Review #370 `[IMPORTANT 1]`: `unfence_and_release_ticket_raw` on an armed/cleaning enforced
/// server ticket MUST keep the ticket & allocations held without tripping a trigger ABORT that
/// rolls back job finalization, and MUST release cleanly once `confirmed_clean`!
#[test]
fn test_review370_i1_unfence_armed_server_ticket_keeps_lock_held_without_aborting_job_tx() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    // Seed a remote job linked to an enforced `gpu0` ticket.
    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
         VALUES ('armed-job', 'peerswarm-armed-job.service', 'local', 'agy', '.', '[\"gpu0\"]', 'golden-run', 'data/a.log', 'data/a.exit', 'running', '2026-12-01T00:00:00Z')",
        [],
    )
    .unwrap();
    let job_id = conn.last_insert_rowid();
    let seq = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    conn.execute(
        "UPDATE resource_tickets SET fenced_job_id = ?1, release_by_epoch = 9999999.0 WHERE seq = ?2",
        params![job_id, seq],
    )
    .unwrap();

    begin_arming_server_ticket(&mut conn, seq, Some("golden-run")).unwrap();
    mark_armed_server_ticket(&mut conn, seq).unwrap();

    // Simulate `finalize_fenced_remote_job_atomic`: unfence + publish job terminal status in ONE tx.
    {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let outcome = unfence_and_release_ticket_raw_checked(&tx, seq, job_id).unwrap();
        assert_eq!(
            outcome,
            UnfenceOutcome::HeldPendingConfirmedCleanup {
                fence_state: Some("armed".to_string())
            }
        );
        tx.execute(
            "UPDATE jobs SET status = 'succeeded', exit_code = 0, remote_phase = 'terminal' WHERE id = ?1",
            params![job_id],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    // Job terminal status published cleanly (NOT rolled back!), while ticket & allocation stay HELD!
    let job_status: String = conn
        .query_row("SELECT status FROM jobs WHERE id = ?1", params![job_id], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(job_status, "succeeded");
    assert_eq!(ticket_row_info(&conn, seq).0, "held");
    assert_eq!(table_count(&conn, "resource_allocations"), 1);
    let release_by: Option<f64> = conn
        .query_row(
            "SELECT release_by_epoch FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(release_by, None, "release_by_epoch must be cleared while cleanup is pending");
    let held_events: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE kind = 'resource.fence_held'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(held_events, 1);

    // Same behavior during `cleaning` (still not confirmed clean).
    begin_cleanup_server_ticket(&mut conn, seq).unwrap();
    {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let outcome = unfence_and_release_ticket_raw_checked(&tx, seq, job_id).unwrap();
        assert_eq!(
            outcome,
            UnfenceOutcome::HeldPendingConfirmedCleanup {
                fence_state: Some("cleaning".to_string())
            }
        );
        tx.commit().unwrap();
    }
    assert_eq!(table_count(&conn, "resource_allocations"), 1);

    // Once `confirmed_clean` with `cleanup_confirmed_at`, unfence releases cleanly!
    {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute(
            "UPDATE server_fences
                SET fence_state = 'confirmed_clean',
                    cleanup_confirmed_at = '2026-12-01T00:05:00Z',
                    updated_at = '2026-12-01T00:05:00Z'
              WHERE ticket_seq = ?1",
            params![seq],
        )
        .unwrap();
        let outcome = unfence_and_release_ticket_raw_checked(&tx, seq, job_id).unwrap();
        assert_eq!(outcome, UnfenceOutcome::Released);
        tx.commit().unwrap();
    }
    assert_eq!(ticket_row_info(&conn, seq).0, "released");
    assert_eq!(table_count(&conn, "resource_allocations"), 0);
}

/// Review #370 `[IMPORTANT 2]`: If `peerswarm.toml` sets `server_fence_enforced = true` while the
/// DB catalog row is NOT `'enforced_server'`, fail closed even for registered runners so no job
/// can ever silently execute unfenced while config claims enforcement is active!
#[test]
fn test_review370_i2_config_db_enforcement_mismatch_fails_closed() {
    let (_tmp, mut ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    // Simulate config flipping `server_fence_enforced = true` BEFORE DB catalog migration ran.
    ws.config
        .resources
        .definitions
        .get_mut("gpu0")
        .unwrap()
        .server_fence_enforced = true;
    assert_eq!(catalog_mode(&conn, "gpu0"), "unenforced_legacy");

    // Registered runner `exec` MUST fail closed on config/DB mismatch!
    let err = exec_with_locks(
        &ws,
        &mut conn,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 1,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec!["true".to_string()],
        },
    )
    .expect_err("registered runner MUST fail closed when config says enforced but DB does not");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("config/DB enforcement mismatch"),
        "unexpected error: {msg}"
    );
    assert_eq!(table_count(&conn, "resource_tickets"), 0);

    // Once DB catalog is properly migrated to `enforced_server`, registered runner succeeds AND is fenced!
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();
    let rc = exec_with_locks(
        &ws,
        &mut conn,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 2,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec!["true".to_string()],
        },
    )
    .unwrap();
    assert_eq!(rc, 0);
    let seq: i64 = conn
        .query_row("SELECT MAX(seq) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ticket_row_info(&conn, seq).5, "enforced_server");
    assert!(get_server_fence(&conn, seq).unwrap().is_some());
}

/// Review #370 `[IMPORTANT 3]`: `migrate_lock_enforcement_mode` MUST refuse downgrading a member
/// lock while an active `'enforced_server'` ticket references a pool containing that member!
#[test]
fn test_review370_i3_downgrade_member_blocked_by_active_enforced_pool_ticket() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    let (my_pid, my_ticks) = current_pid_and_ticks();

    // Promote `gpu0` -> upgrades `gpu_pool` to `'enforced_server'` too!
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();
    assert_eq!(catalog_mode(&conn, "gpu_pool"), "enforced_server");

    // Enqueue an active `'enforced_server'` ticket referencing the pool `["gpu_pool"]`!
    let pool_seq = insert_v26_queued_ticket(&conn, r#"["gpu_pool"]"#, my_pid, my_ticks, 0);
    assert_eq!(ticket_row_info(&conn, pool_seq).5, "enforced_server");

    // Attempting to downgrade `gpu0` MUST fail while `gpu_pool` has an active enforced ticket!
    let err = migrate_lock_enforcement_mode(
        &mut conn,
        "gpu0",
        LockEnforcementMode::UnenforcedLegacy,
    )
    .expect_err("downgrading member lock must be refused while pool has active enforced ticket");
    assert!(
        format!("{err:#}").contains("active enforced_server ticket"),
        "unexpected error: {err:#}"
    );
    assert_eq!(catalog_mode(&conn, "gpu0"), "enforced_server");
    assert_eq!(catalog_mode(&conn, "gpu_pool"), "enforced_server");

    // Release pool ticket -> downgrade now succeeds cleanly!
    manual_release(&mut conn, pool_seq, true).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::UnenforcedLegacy)
        .unwrap();
    assert_eq!(catalog_mode(&conn, "gpu0"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "gpu_pool"), "unenforced_legacy");
}

/// Review #370 `[IMPORTANT 5]`: Even when `[resources.definitions]` is empty, unknown lock names
/// are cleanly refused with a user-facing error (never treated as cpu_only or unenforced_legacy),
/// while built-in locks (`build`, `gpu0`, `kakapo`) continue working cleanly!
#[test]
fn test_review370_i5_empty_definitions_refuses_unknown_lock_cleanly_while_accepting_builtins() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(
        repo.join("peerswarm.toml"),
        r#"
[project]
name = "empty-defs-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#,
    )
    .unwrap();
    let ws = Workspace::load_from_root(repo).unwrap();
    assert!(ws.config.resources.definitions.is_empty());
    let mut conn = open_workspace_db(&ws).unwrap();

    // Unknown lock name is refused cleanly BEFORE hitting SQLite triggers!
    let err = acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["unknown-mystery-lock".to_string()],
        false,
        false,
        0,
        Some(30),
        false,
        5,
        "agy",
        "cmd",
        &TicketMeta::default(),
    )
    .expect_err("unknown lock must be refused even when [resources.definitions] is empty");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("unknown resource 'unknown-mystery-lock'"),
        "expected clear user-facing error, got: {msg}"
    );
    assert_eq!(table_count(&conn, "resource_tickets"), 0);

    // Built-in locks (`build`, `gpu0`, `kakapo`) still work cleanly with empty definitions!
    for builtin in ["build", "gpu0", "kakapo"] {
        let g = acquire_ticket_with_meta(
            &ws,
            &mut conn,
            &[builtin.to_string()],
            false,
            false,
            0,
            Some(30),
            false,
            5,
            "agy",
            "cmd",
            &TicketMeta::default(),
        )
        .unwrap()
        .expect("built-in lock should grant cleanly with empty definitions");
        release_ticket(&mut conn, g.ticket_seq).unwrap();
    }
}

/// Review #370 `[IMPORTANT 6]`: Adding an already-`enforced_server` member to an existing
/// `unenforced_legacy` pool MUST upgrade the pool's catalog mode to `enforced_server` inside
/// `sync_resource_lock_catalog` and bump `catalog_version` atomically!
#[test]
fn test_review370_i6_adding_enforced_member_to_existing_pool_upgrades_pool_atomically() {
    let (_tmp, mut ws) = make_workspace("");
    let open_legacy = create_legacy_db_and_open_conn(&ws, 23);
    let mut conn = open_workspace_db(&ws).unwrap();
    let (my_pid, my_ticks) = current_pid_and_ticks();

    // Initially `seed_pool` has members ["kakapo", "cassowary"] -> 'unenforced_legacy'.
    assert_eq!(catalog_mode(&conn, "seed_pool"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "seed_pool.lock"), "unenforced_legacy");

    // Promote `gpu0` to `'enforced_server'`.
    let ver_after_gpu0 =
        migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer)
            .unwrap();
    assert_eq!(catalog_mode(&conn, "seed_pool"), "unenforced_legacy");

    // Now add `gpu0` as a new member of existing `seed_pool` and re-sync catalog!
    ws.config
        .resources
        .pools
        .get_mut("seed_pool")
        .unwrap()
        .members
        .push("gpu0".to_string());
    sync_resource_lock_catalog(&mut conn, &ws).unwrap();

    // `seed_pool` AND `seed_pool.lock` MUST now be `'enforced_server'`, with bumped `catalog_version`!
    assert_eq!(catalog_mode(&conn, "seed_pool"), "enforced_server");
    assert_eq!(catalog_mode(&conn, "seed_pool.lock"), "enforced_server");
    assert_eq!(current_catalog_version(&conn).unwrap(), ver_after_gpu0 + 1);

    // Immutability triggers remain armed after upgrade!
    assert!(conn
        .execute(
            "UPDATE resource_lock_catalog SET enforcement_mode = 'unenforced_legacy' WHERE resource = 'seed_pool'",
            [],
        )
        .is_err());

    // Old connection inserting `["seed_pool"]` is NOW refused at BEFORE INSERT!
    assert!(open_legacy
        .execute(
            "INSERT INTO resource_tickets (
                resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                owner, command, created_at
             ) VALUES ('[\"seed_pool\"]', 0, 0, 'queued', ?1, ?2, 'old', 'cmd', '2026-12-01T00:00:00Z')",
            params![my_pid, my_ticks],
        )
        .is_err());

    // v26 ticket on `["seed_pool"]` is stamped `'enforced_server'` at the new `catalog_version`!
    let pool_seq = insert_v26_queued_ticket(&conn, r#"["seed_pool"]"#, my_pid, my_ticks, 0);
    let (_, _, _, _, _, mode, cver) = ticket_row_info(&conn, pool_seq);
    assert_eq!(mode, "enforced_server");
    assert_eq!(cver, ver_after_gpu0 + 1);
}

/// Review #375 `[IMPORTANT 1]` + `[NIT 1]`:
/// - `reap_dead_in_tx` emits a deduplicated `resource.fence_held` alert ONCE per dead-owner armed
///   server ticket (even when `release_by_epoch` was already `NULL`).
/// - `exec_with_locks` passes specific reasons (`exit`, `preflight_failed`, `spawn_failed`) instead
///   of hardcoding `pre_arm_cancel`, and logs `resource.fence_held` if post-exit release is refused.
#[test]
fn test_review375_i1_dead_owner_armed_ticket_logs_once_and_exec_reasons_and_refusal_logged() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    // 1. Dead owner of an armed ticket with `release_by_epoch = NULL` (unbounded) -> logged ONCE
    //    across repeated reap polls while lock remains held!
    let seq_armed = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    begin_arming_server_ticket(&mut conn, seq_armed, Some("golden-run")).unwrap();
    mark_armed_server_ticket(&mut conn, seq_armed).unwrap();
    conn.execute(
        "UPDATE resource_tickets
            SET pid = 999999995, pid_start_ticks = 1, release_by_epoch = NULL
          WHERE seq = ?1",
        params![seq_armed],
    )
    .unwrap();

    for _ in 0..3 {
        assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 0);
        assert_eq!(table_count(&conn, "resource_allocations"), 1);
    }
    let dead_alert_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events
              WHERE kind = 'resource.fence_held'
                AND summary LIKE '%died while holding enforced server ticket%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        dead_alert_count, 1,
        "dead-owner armed fence alert must be emitted exactly once across repeated reaps"
    );

    begin_cleanup_server_ticket(&mut conn, seq_armed).unwrap();
    confirm_clean_and_release_server_ticket(&mut conn, seq_armed).unwrap();

    // 2. Specific release reasons in `exec_with_locks`: `exit`, `preflight_failed`, `spawn_failed`.
    let rc_ok = exec_with_locks(
        &ws,
        &mut conn,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 2,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec!["true".to_string()],
        },
    )
    .unwrap();
    assert_eq!(rc_ok, 0);
    let seq_exit: i64 = conn
        .query_row("SELECT MAX(seq) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ticket_row_info(&conn, seq_exit).4.as_deref(), Some("exit"));

    let rc_pf = exec_with_locks(
        &ws,
        &mut conn,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 2,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: Some("false"),
            preflight_at_grant: true,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec!["true".to_string()],
        },
    )
    .unwrap();
    assert_eq!(rc_pf, peerswarm::resource::EXIT_PREFLIGHT_FAILED);
    let seq_pf: i64 = conn
        .query_row("SELECT MAX(seq) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        ticket_row_info(&conn, seq_pf).4.as_deref(),
        Some("preflight_failed")
    );

    let spawn_err = exec_with_locks(
        &ws,
        &mut conn,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 2,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec!["/nonexistent/peerswarm-spawn-test-bin".to_string()],
        },
    );
    assert!(spawn_err.is_err());
    let seq_spawn: i64 = conn
        .query_row("SELECT MAX(seq) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        ticket_row_info(&conn, seq_spawn).4.as_deref(),
        Some("spawn_failed")
    );

    // 3. When a ticket is armed while the child is running and exits without confirming cleanup,
    //    `exec_with_locks` logs `resource.fence_held` instead of silently swallowing the refusal!
    let db_path_str = ws.db_path.to_str().unwrap().to_string();
    let arm_py = "import sqlite3, sys, os; c=sqlite3.connect(sys.argv[1]); \
                  seq=int(os.environ['PEERSWARM_RESOURCE_TICKET']); \
                  c.execute(\"UPDATE server_fences SET fence_state='arming', updated_at='2026-12-01T00:00:00Z' WHERE ticket_seq=?\", (seq,)); \
                  c.commit()";
    let rc_armed_exit = exec_with_locks(
        &ws,
        &mut conn,
        ExecOptions {
            locks: vec!["gpu0".to_string()],
            exclusive: false,
            wait_secs: 2,
            max_run_secs: Some(30),
            no_backfill: false,
            stop_grace_secs: 5,
            is_gate: false,
            preflight: None,
            preflight_at_grant: false,
            preflight_timeout_secs: 10,
            owner: "agy",
            task: None,
            branch: None,
            sha: None,
            runner_id: Some("golden-run"),
            nice: None,
            command: vec![
                "python3".to_string(),
                "-c".to_string(),
                arm_py.to_string(),
                db_path_str,
            ],
        },
    )
    .unwrap();
    assert_eq!(rc_armed_exit, 0);
    let seq_armed_exit: i64 = conn
        .query_row("SELECT MAX(seq) FROM resource_tickets", [], |r| r.get(0))
        .unwrap();
    // Ticket stayed HELD and refusal event was recorded!
    assert_eq!(ticket_row_info(&conn, seq_armed_exit).0, "held");
    assert_eq!(table_count(&conn, "resource_allocations"), 1);
    let refused_events: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events
              WHERE kind = 'resource.fence_held'
                AND summary LIKE '%Refused releasing ticket%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(refused_events, 1);

    begin_cleanup_server_ticket(&mut conn, seq_armed_exit).unwrap();
    confirm_clean_and_release_server_ticket(&mut conn, seq_armed_exit).unwrap();
}

/// Review #375 `[IMPORTANT 2]`: Enclosing-gate nested acquisitions of `'enforced_server'` locks
/// MUST fail closed early with `EXIT_NESTED_REFUSED` (never creating a nested ticket with 0
/// allocations that can never be armed), while CPU-only gates continue nesting cleanly!
#[test]
fn test_review375_i2_nested_enclosing_gate_refuses_enforced_server_lock() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    // Acquire outer gate holding `gpu0`.
    let gate_grant = acquire_ticket_with_runner(
        &ws,
        &mut conn,
        &["gpu0".to_string()],
        false,
        true, // is_gate = true
        0,
        Some(300),
        false,
        10,
        "agy",
        "outer-gate",
        &TicketMeta::default(),
        Some("golden-run"),
    )
    .unwrap()
    .expect("outer gate grant should succeed");
    let before_tickets = table_count(&conn, "resource_tickets");

    // Nested acquisition of enforced `gpu0` inside the gate MUST fail closed with EXIT_NESTED_REFUSED!
    let nested_res = acquire_ticket_with_runner(
        &ws,
        &mut conn,
        &["gpu0".to_string()],
        false,
        false,
        0,
        Some(60),
        false,
        10,
        "agy",
        "inner-job",
        &TicketMeta::default(),
        Some("golden-run"),
    )
    .unwrap();
    assert_eq!(
        nested_res.unwrap_err(),
        peerswarm::resource::EXIT_NESTED_REFUSED
    );
    assert_eq!(
        table_count(&conn, "resource_tickets"),
        before_tickets,
        "refused nested enforced_server ticket must leave zero rows"
    );
    release_ticket(&mut conn, gate_grant.ticket_seq).unwrap();

    // CPU-only gate (`build`) still permits nested `build` acquisition cleanly!
    let cpu_gate = acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["build".to_string()],
        false,
        true,
        0,
        Some(300),
        false,
        10,
        "agy",
        "cpu-gate-outer",
        &TicketMeta::default(),
    )
    .unwrap()
    .expect("cpu gate grant should succeed");
    let cpu_nested = acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["build".to_string()],
        false,
        false,
        0,
        Some(60),
        false,
        10,
        "agy",
        "cpu-nested",
        &TicketMeta::default(),
    )
    .unwrap()
    .expect("nested CPU lock inside CPU gate must still succeed");

    // Review #389 NIT1: this stamped nested grant never allocated independently.
    // Reopening must not mistake the historical granted_at heuristic for an allocation.
    let nested_seq = cpu_nested.ticket_seq;
    assert_eq!(ticket_row_info(&conn, nested_seq).2, 0);
    drop(conn);
    let mut conn = open_workspace_db(&ws).unwrap();
    assert_eq!(ticket_row_info(&conn, nested_seq).2, 0);
    release_ticket(&mut conn, cpu_nested.ticket_seq).unwrap();
    release_ticket(&mut conn, cpu_gate.ticket_seq).unwrap();
}

/// Review #375 `[NIT 2]`: `manual_release --force` on a fenced `pending_check` enforced ticket
/// MUST clear `fenced_job_id = NULL` (consistent with queued and confirmed_clean branches).
#[test]
fn test_review375_nit2_manual_release_force_clears_fenced_job_id_on_pending_check() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    let seq = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    conn.execute(
        "UPDATE resource_tickets SET fenced_job_id = 42 WHERE seq = ?1",
        params![seq],
    )
    .unwrap();

    manual_release(&mut conn, seq, true).unwrap();
    assert_eq!(ticket_row_info(&conn, seq).0, "released");
    let fenced_after: Option<i64> = conn
        .query_row(
            "SELECT fenced_job_id FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        fenced_after, None,
        "manual_release --force on pending_check ticket must clear fenced_job_id"
    );
    assert_eq!(
        get_server_fence(&conn, seq).unwrap().unwrap().fence_state,
        "pre_arm_cancelled"
    );
    assert_eq!(table_count(&conn, "resource_allocations"), 0);
}

/// Review #375 `[NIT 3]`: Deleting a `confirmed_clean` (or `pre_arm_cancelled`) ALREADY-RELEASED
/// ticket MUST succeed with `PRAGMA foreign_keys = ON` (cascading cleanly to `server_fences`),
/// while active/unreleased fences remain strictly undeletable!
#[test]
fn test_review375_nit3_confirmed_clean_released_ticket_delete_cascades_cleanly() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    // 1. Active armed ticket: BOTH direct fence delete AND ticket delete MUST fail!
    let seq = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    begin_arming_server_ticket(&mut conn, seq, Some("golden-run")).unwrap();
    mark_armed_server_ticket(&mut conn, seq).unwrap();
    assert!(conn
        .execute("DELETE FROM server_fences WHERE ticket_seq = ?1", params![seq])
        .is_err());
    assert!(conn
        .execute("DELETE FROM resource_tickets WHERE seq = ?1", params![seq])
        .is_err());

    // 2. Confirmed-clean + released ticket: ticket DELETE succeeds and cascades to `server_fences`!
    begin_cleanup_server_ticket(&mut conn, seq).unwrap();
    confirm_clean_and_release_server_ticket(&mut conn, seq).unwrap();
    conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![seq])
        .expect("deleting a confirmed_clean released ticket must cascade cleanly");
    assert_eq!(table_count(&conn, "resource_tickets"), 0);
    assert_eq!(table_count(&conn, "server_fences"), 0);

    // 3. `pre_arm_cancelled` + released ticket also cascades cleanly!
    let seq2 = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    assert!(conn
        .execute("DELETE FROM server_fences WHERE ticket_seq = ?1", params![seq2])
        .is_err());
    pre_arm_cancel_server_ticket(&mut conn, seq2, "pre_arm_cancel").unwrap();
    conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![seq2])
        .expect("deleting a pre_arm_cancelled released ticket must cascade cleanly");
    assert_eq!(table_count(&conn, "resource_tickets"), 0);
    assert_eq!(table_count(&conn, "server_fences"), 0);
}

fn fence_held_alert_marker(conn: &Connection, seq: i64) -> Option<String> {
    conn.query_row(
        "SELECT fence_held_alerted_at FROM resource_tickets WHERE seq = ?1",
        params![seq],
        |r| r.get(0),
    )
    .unwrap()
}

fn fence_held_event_count(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM events WHERE kind = 'resource.fence_held'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// Reviews #378 I2 and #389 I1: dead-owner alert deduplication uses a ticket PK marker
/// rather than scanning events. It survives event pruning, including after a reopen.
#[test]
fn test_dead_owner_fence_held_alert_dedup_uses_ticket_marker() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    let seq = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    begin_arming_server_ticket(&mut conn, seq, Some("golden-run")).unwrap();
    mark_armed_server_ticket(&mut conn, seq).unwrap();
    assert!(fence_held_alert_marker(&conn, seq).is_none());

    conn.execute(
        "UPDATE resource_tickets
            SET pid = 999999994, pid_start_ticks = 1, release_by_epoch = NULL
          WHERE seq = ?1",
        params![seq],
    )
    .unwrap();

    assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 0);
    let marker = fence_held_alert_marker(&conn, seq).expect("first reap stamps the ticket");
    assert_eq!(fence_held_event_count(&conn), 1);
    conn.execute("DELETE FROM events", []).unwrap();
    drop(conn);
    let mut conn = open_workspace_db(&ws).unwrap();
    assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 0);
    assert_eq!(fence_held_event_count(&conn), 0);
    assert_eq!(fence_held_alert_marker(&conn, seq).as_deref(), Some(marker.as_str()));

    begin_cleanup_server_ticket(&mut conn, seq).unwrap();
    confirm_clean_and_release_server_ticket(&mut conn, seq).unwrap();
}

/// Review #389 I1: persisted incomplete held-ticket recovery must alert even without a
/// corresponding fence row, and even if there was never a release deadline. Fixture is a
/// temp DB only; no actual resource acquisition or host contact occurs.
#[test]
fn test_dead_owner_missing_fence_holds_and_alerts_once_without_a_deadline() {
    for deadline in [None, Some(1_800_000_000.0)] {
        let (_tmp, ws) = make_workspace("");
        let mut conn = open_workspace_db(&ws).unwrap();
        migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer)
            .unwrap();
        let seq = insert_v26_queued_ticket(&conn, r#"["gpu0"]"#, 999999994, 1, 0);
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index)
             VALUES (?1, 'gpu0', 0)",
            params![seq],
        )
        .unwrap();
        conn.execute(
            "UPDATE resource_tickets SET state = 'held', granted_at = '2026-12-01T00:00:01Z',
                release_by_epoch = ?1 WHERE seq = ?2",
            params![deadline, seq],
        )
        .unwrap();
        assert!(get_server_fence(&conn, seq).unwrap().is_none());
        assert!(fence_held_alert_marker(&conn, seq).is_none());
        assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 0);
        let marker = fence_held_alert_marker(&conn, seq).expect("first reap stamps the ticket");
        assert_eq!(ticket_row_info(&conn, seq).0, "held");
        assert_eq!(table_count(&conn, "resource_allocations"), 1);
        let remaining_deadline: Option<f64> = conn.query_row(
            "SELECT release_by_epoch FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        ).unwrap();
        assert_eq!(remaining_deadline, None);
        assert_eq!(fence_held_event_count(&conn), 1);
        conn.execute("DELETE FROM events", []).unwrap();
        drop(conn);

        let mut conn = open_workspace_db(&ws).unwrap();
        assert_eq!(reap_dead_tickets(&mut conn).unwrap(), 0);
        assert_eq!(fence_held_event_count(&conn), 0);
        assert_eq!(fence_held_alert_marker(&conn, seq).as_deref(), Some(marker.as_str()));
        assert_eq!(ticket_row_info(&conn, seq).0, "held");
        assert_eq!(table_count(&conn, "resource_allocations"), 1);
    }
}

/// Review #389 I2: a forward migration replaces stale definitions of its owned triggers
/// in its caller transaction; rollback restores the previous definition and committed reopen
/// does not recreate/alter trigger definitions.
#[test]
fn test_forward_migration_replaces_owned_triggers_atomically() {
    use peerswarm::server_fence_schema::apply_v26_schema;
    use rusqlite::TransactionBehavior;

    let (_tmp, ws) = make_workspace("");
    let mut older = create_legacy_db_and_open_conn(&ws, 24);
    // A harmless earlier definition with the same name as a new trigger.
    older.execute_batch(
        "CREATE TRIGGER trg_v26_ticket_monotone_flags AFTER UPDATE ON resource_tickets
         BEGIN SELECT 1; END;",
    ).unwrap();
    let trigger_sql = |conn: &Connection| -> String {
        conn.query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1",
            params![TRG_TICKET_MONOTONE_FLAGS],
            |r| r.get(0),
        ).unwrap()
    };
    let original_sql = trigger_sql(&older);
    {
        let tx = older.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        apply_v26_schema(&tx).unwrap();
        assert_ne!(trigger_sql(&tx), original_sql);
        tx.rollback().unwrap();
    }
    assert_eq!(trigger_sql(&older), original_sql);
    assert_eq!(get_meta(&older, "version").as_deref(), Some("24"));
    drop(older);

    let conn = open_workspace_db(&ws).unwrap();
    assert_eq!(get_meta(&conn, "version").as_deref(), Some("26"));
    let installed = trigger_sql(&conn);
    assert!(installed.contains("ever_allocated is monotone"));
    assert_ne!(installed, original_sql);
    let schema_version: i64 = conn.query_row("PRAGMA schema_version", [], |r| r.get(0)).unwrap();
    drop(conn);
    let conn = open_workspace_db(&ws).unwrap();
    assert_eq!(trigger_sql(&conn), installed);
    assert_eq!(conn.query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0)).unwrap(), schema_version);
}

/// A same-version partial schema must fail closed rather than perform DDL on reopen.
#[test]
fn test_same_version_incomplete_fence_schema_refuses_to_skip() {
    for (damage, expected) in [
        ("DROP TRIGGER trg_v26_ticket_monotone_flags", "missing expected trigger 'trg_v26_ticket_monotone_flags'"),
        ("ALTER TABLE resource_tickets DROP COLUMN fence_held_alerted_at", "missing expected column 'resource_tickets.fence_held_alerted_at'"),
        ("DROP TABLE resource_lock_catalog_pools", "missing expected table 'resource_lock_catalog_pools'"),
    ] {
        let (_tmp, ws) = make_workspace("");
        let conn = open_workspace_db(&ws).unwrap();
        conn.execute_batch(damage).unwrap();
        let before: i64 = conn.query_row("PRAGMA schema_version", [], |r| r.get(0)).unwrap();
        drop(conn);
        let err = open_workspace_db(&ws).expect_err("incomplete schema must not open");
        assert!(format!("{err:#}").contains(expected), "unexpected error: {err:#}");
        let raw = Connection::open(&ws.db_path).unwrap();
        let after: i64 = raw.query_row("PRAGMA schema_version", [], |r| r.get(0)).unwrap();
        assert_eq!(before, after);
    }
}

/// Review #378 `[IMPORTANT 3]`: Direct `migrate_lock_enforcement_mode` on a pool name MUST be
/// refused (pool enforcement mode is always derived solely from its member locks' strictest mode).
#[test]
fn test_review378_i3_direct_pool_migration_refused() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    let ver_before = current_catalog_version(&conn).unwrap();

    for pool in ["gpu_pool", "seed_pool", "gpu_pool.lock"] {
        let err = migrate_lock_enforcement_mode(&mut conn, pool, LockEnforcementMode::EnforcedServer)
            .expect_err("direct pool migration must be refused");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("is derived automatically from its member locks"),
            "unexpected error for {pool}: {msg}"
        );
    }
    assert_eq!(catalog_mode(&conn, "gpu_pool"), "unenforced_legacy");
    assert_eq!(catalog_mode(&conn, "seed_pool"), "unenforced_legacy");
    assert_eq!(current_catalog_version(&conn).unwrap(), ver_before);
}

/// Review #378 `[IMPORTANT 5]`: Passing a resource pool name directly to `--locks` MUST be
/// refused by `canonicalize_resources` / `acquire_ticket_with_meta` with guidance to use
/// `peerswarm resource pick --pool <name>` instead of silently creating a pool-named ticket.
#[test]
fn test_review378_i5_pool_name_refused_as_direct_lock() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();

    let canon_err = ws
        .canonicalize_resources(&["gpu_pool".to_string()])
        .expect_err("pool name must be refused by canonicalize_resources");
    let canon_msg = format!("{canon_err:#}");
    assert!(
        canon_msg.contains("is a resource pool, not a lock")
            && canon_msg.contains("peerswarm resource pick --pool gpu_pool"),
        "unexpected canonicalize error: {canon_msg}"
    );

    let acq_err = acquire_ticket_with_meta(
        &ws,
        &mut conn,
        &["seed_pool".to_string()],
        false,
        false,
        0,
        Some(30),
        false,
        5,
        "agy",
        "cmd",
        &TicketMeta::default(),
    )
    .expect_err("pool name must be refused by acquire_ticket_with_meta");
    let acq_msg = format!("{acq_err:#}");
    assert!(
        acq_msg.contains("is a resource pool, not a lock")
            && acq_msg.contains("peerswarm resource pick --pool seed_pool"),
        "unexpected acquire error: {acq_msg}"
    );
    assert_eq!(table_count(&conn, "resource_tickets"), 0);
}

/// Review #378 `[NIT 2]`: `unfence_and_release_ticket_raw_checked` on a never-armed
/// `pending_check` enforced server ticket MUST transition the fence to `pre_arm_cancelled`,
/// stamp `cancel_reason = 'job_finalized'`, clear `fenced_job_id`, and release allocations.
#[test]
fn test_review378_nit2_unfence_never_armed_pending_check_sets_cancel_reason() {
    let (_tmp, ws) = make_workspace("");
    let mut conn = open_workspace_db(&ws).unwrap();
    migrate_lock_enforcement_mode(&mut conn, "gpu0", LockEnforcementMode::EnforcedServer).unwrap();

    conn.execute(
        "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at)
         VALUES ('never-armed-job', 'peerswarm-never-armed.service', 'local', 'agy', '.', '[\"gpu0\"]', 'golden-run', 'data/n.log', 'data/n.exit', 'running', '2026-12-01T00:00:00Z')",
        [],
    )
    .unwrap();
    let job_id = conn.last_insert_rowid();
    let seq = grant_ticket_for_test(&ws, &mut conn, &["gpu0"]);
    conn.execute(
        "UPDATE resource_tickets SET fenced_job_id = ?1 WHERE seq = ?2",
        params![job_id, seq],
    )
    .unwrap();

    {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let outcome = unfence_and_release_ticket_raw_checked(&tx, seq, job_id).unwrap();
        assert_eq!(outcome, UnfenceOutcome::Released);
        tx.commit().unwrap();
    }

    let (state, _, _, ever_armed, cancel_reason, mode, _) = ticket_row_info(&conn, seq);
    assert_eq!(state, "released");
    assert_eq!(ever_armed, 0);
    assert_eq!(mode, "enforced_server");
    assert_eq!(cancel_reason.as_deref(), Some("job_finalized"));
    let fenced_after: Option<i64> = conn
        .query_row(
            "SELECT fenced_job_id FROM resource_tickets WHERE seq = ?1",
            params![seq],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fenced_after, None);
    assert_eq!(
        get_server_fence(&conn, seq).unwrap().unwrap().fence_state,
        "pre_arm_cancelled"
    );
    assert_eq!(table_count(&conn, "resource_allocations"), 0);
}
