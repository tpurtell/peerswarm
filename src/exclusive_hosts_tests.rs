use super::*;
use crate::proc_util::current_pid_and_ticks;
use rusqlite::params;

const CLUSTER_TOML: &str = r#"
[project]
name = "exclusive-hosts-unit"
master = "agy"

[telemetry]
host_aliases = { local = "raptor" }

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"

[resources]
order = ["sparks", "gpu0", "gpu1", "rhea", "moa", "kakapo", "cassowary", "maxq", "maxq-build", "build", "export-mem", "cpu-gate"]

[resources.definitions.sparks]
capacity = 1
description = "Serving Spark pool"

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
default_build_jobs = 8
pressure_check = true

[resources.definitions.build]
capacity = 5

[resources.definitions.export-mem]
capacity = 1

[resources.definitions.cpu-gate]
capacity = 3

[resources.pools.lan_seeds]
members = ["kakapo", "cassowary"]
fallback = ["rhea", "moa"]

[[remote_hosts]]
host = "maxq"
role = "quant-and-cpu-gate"

[[remote_hosts]]
host = "kakapo"
role = "lan-build-seed"

[[remote_hosts]]
host = "cassowary"
role = "lan-build-seed"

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

const SPARKS: [&str; 6] = ["ostrich", "dodo", "emu", "kiwi", "rhea", "moa"];
const ALL_HOSTS: [&str; 10] = ["raptor", "maxq", "kakapo", "cassowary", "ostrich", "dodo", "emu", "kiwi", "rhea", "moa"];

fn workspace(toml: &str) -> (tempfile::TempDir, Workspace) {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::write(repo.join("peerswarm.toml"), toml).unwrap();
    let ws = Workspace::load_from_root(repo).unwrap();
    (tmp, ws)
}

struct Ticket<'a> {
    seq: i64,
    resources: &'a [&'a str],
    held: bool,
    exclusive: bool,
    owner: &'a str,
    command: &'a str,
    job_id: Option<i64>,
    task: Option<&'a str>,
}

impl<'a> Ticket<'a> {
    fn new(seq: i64, resources: &'a [&'a str], held: bool, exclusive: bool) -> Self {
        Ticket { seq, resources, held, exclusive, owner: "claude", command: "true", job_id: None, task: None }
    }
}

fn insert(conn: &Connection, t: &Ticket<'_>) {
    let (pid, ticks) = current_pid_and_ticks();
    conn.execute(
        "INSERT INTO resource_tickets (seq, resources_json, exclusive, state, pid, pid_start_ticks,
            owner, command, job_id, task, created_at, granted_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, '2026-12-10T14:00:00Z', ?11)",
        params![
            t.seq,
            serde_json::to_string(t.resources).unwrap(),
            t.exclusive as i64,
            if t.held { "held" } else { "queued" },
            pid,
            ticks,
            t.owner,
            t.command,
            t.job_id,
            t.task,
            if t.held { Some("2026-12-10T14:00:01Z") } else { None },
        ],
    )
    .unwrap();
}

fn insert_job(conn: &Connection, id: i64, peer: &str, ticket_seq: i64) {
    conn.execute(
        "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file,
            started_at, status, ticket_seq)
         VALUES (?1, 'fixture', ?2, 'local', ?3, '.', 'secret-cmd --token abc', 'log', 'exit',
            '2026-12-10T14:00:00Z', 'running', ?4)",
        params![id, format!("peerswarm-job-fixture-{id}.service"), peer, ticket_seq],
    )
    .unwrap();
}

fn report(ws: &Workspace, conn: &mut Connection, opts: ExclusiveHostsOptions) -> ExclusiveHostsReport {
    exclusive_hosts(ws, conn, &opts).unwrap()
}

fn reason<'a>(rep: &'a ExclusiveHostsReport, host: &str) -> Option<&'a str> {
    rep.hosts[host].reason.as_deref()
}

#[test]
fn idle_cluster_maps_every_host_with_locks_and_groups() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(rep.schema, 1);
    assert_eq!(rep.reaped, 0);
    assert!(!rep.unmapped_exclusive);
    assert!(rep.unmapped_tickets.is_empty());
    let mut names: Vec<&str> = rep.hosts.keys().map(String::as_str).collect();
    names.sort();
    let mut want = ALL_HOSTS.to_vec();
    want.sort();
    assert_eq!(names, want);
    for h in rep.hosts.values() {
        assert!(!h.in_use, "{} idle", h.host);
        assert!(h.reason.is_none() && h.holder.is_none() && h.ticket_seq.is_none());
        assert!(h.blocking_resources.is_empty());
        assert_eq!(h.is_local, h.host == "raptor");
    }
    let lock = |h: &str| (rep.hosts[h].shared_lock.as_deref(), rep.hosts[h].capacity);
    assert_eq!(lock("raptor"), (Some("build"), 5));
    assert_eq!(lock("maxq"), (Some("maxq-build"), 3));
    assert_eq!(lock("kakapo"), (Some("kakapo"), 3));
    assert_eq!(lock("cassowary"), (Some("cassowary"), 3));
    for s in ["ostrich", "dodo", "emu", "kiwi"] {
        assert_eq!(lock(s), (Some("sparks"), 1));
    }
    assert_eq!(lock("rhea"), (Some("rhea"), 1));
    assert_eq!(lock("moa"), (Some("moa"), 1));
    assert!(rep.hosts["maxq"].pressure_check);
    assert!(!rep.hosts["raptor"].pressure_check);
}

#[test]
fn conflict_group_is_sparks_for_all_six_sparks_only() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for s in SPARKS {
        assert_eq!(rep.hosts[s].conflict_group.as_deref(), Some("sparks"), "{s}");
    }
    for h in ["raptor", "maxq", "kakapo", "cassowary"] {
        assert_eq!(rep.hosts[h].conflict_group, None, "{h}");
    }
}

#[test]
fn explicit_hosts_override_the_spark_role_default() {
    let toml = CLUSTER_TOML.replace(
        "description = \"Serving Spark pool\"",
        "description = \"Serving Spark pool\"\nhosts = [\"ostrich\", \"dodo\"]",
    );
    let (_tmp, ws) = workspace(&toml);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(1, &["sparks"], true, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep, "ostrich"), Some(REASON_SERVING_LOCK_HELD));
    assert_eq!(reason(&rep, "dodo"), Some(REASON_SERVING_LOCK_HELD));
    for h in ["emu", "kiwi", "rhea", "moa", "raptor"] {
        assert!(!rep.hosts[h].in_use, "{h}");
    }
    assert_eq!(rep.hosts["emu"].shared_lock, None);
    assert_eq!(rep.hosts["emu"].capacity, 0);
    assert_eq!(rep.hosts["emu"].conflict_group, None);
}

#[test]
fn non_exclusive_sparks_ticket_is_a_serving_lock_on_all_six_sparks() {
    // The live DB's sparks tickets are all exclusive=0: they must still put every Spark in use.
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(7, &["sparks", "gpu0", "gpu1"], true, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for s in SPARKS {
        let h = &rep.hosts[s];
        assert!(h.in_use, "{s}");
        assert_eq!(h.reason.as_deref(), Some(REASON_SERVING_LOCK_HELD));
        assert_eq!(h.ticket_seq, Some(7));
        assert_eq!(h.blocking_resources, vec!["sparks".to_string()]);
    }
    // gpu0/gpu1 are capacity-1 but not raptor's shared lock: raptor stays free.
    assert!(!rep.hosts["raptor"].in_use);
}

#[test]
fn queued_serving_lock_and_own_capacity_one_lock() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(3, &["rhea"], false, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep, "rhea"), Some(REASON_SERVING_LOCK_QUEUED));
    assert_eq!(rep.hosts["rhea"].blocking_resources, vec!["rhea".to_string()]);
    for h in ["moa", "ostrich", "raptor"] {
        assert!(!rep.hosts[h].in_use, "{h}");
    }
}

#[test]
fn non_exclusive_counting_and_secondary_locks_do_not_mark_a_host() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(1, &["build", "export-mem"], true, false));
    insert(&conn, &Ticket::new(2, &["maxq"], true, false));
    insert(&conn, &Ticket::new(3, &["maxq-build"], true, false));
    insert(&conn, &Ticket::new(4, &["kakapo"], false, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in rep.hosts.values() {
        assert!(!h.in_use, "{} must stay free", h.host);
    }
}

#[test]
fn exclusive_held_and_queued_map_to_their_host() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(10, &["kakapo"], true, true));
    insert(&conn, &Ticket::new(11, &["cassowary"], false, true));
    insert(&conn, &Ticket::new(12, &["gpu0", "gpu1"], true, true));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep, "kakapo"), Some(REASON_EXCLUSIVE_HELD));
    assert_eq!(rep.hosts["kakapo"].ticket_seq, Some(10));
    assert_eq!(reason(&rep, "cassowary"), Some(REASON_EXCLUSIVE_QUEUED));
    assert_eq!(rep.hosts["cassowary"].ticket_seq, Some(11));
    assert_eq!(reason(&rep, "raptor"), Some(REASON_EXCLUSIVE_HELD));
    assert_eq!(rep.hosts["raptor"].blocking_resources, vec!["gpu0".to_string(), "gpu1".to_string()]);
    for h in ["maxq", "ostrich", "rhea"] {
        assert!(!rep.hosts[h].in_use, "{h}");
    }
}

#[test]
fn reason_precedence_on_one_host() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    // rhea: serving_lock_queued (seq 1) < exclusive_queued (2) < serving_lock_held (3) < exclusive_held (4).
    insert(&conn, &Ticket::new(1, &["rhea"], false, false));
    let r = |conn: &mut Connection| report(&ws, conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&r(&mut conn), "rhea"), Some(REASON_SERVING_LOCK_QUEUED));
    insert(&conn, &Ticket::new(2, &["moa", "rhea"], false, true));
    assert_eq!(reason(&r(&mut conn), "rhea"), Some(REASON_EXCLUSIVE_QUEUED));
    insert(&conn, &Ticket::new(3, &["sparks"], true, false));
    let rep = r(&mut conn);
    assert_eq!(reason(&rep, "rhea"), Some(REASON_SERVING_LOCK_HELD));
    assert_eq!(rep.hosts["rhea"].ticket_seq, Some(3));
    assert_eq!(rep.hosts["rhea"].blocking_resources, vec!["sparks".to_string(), "rhea".to_string()]);
    insert(&conn, &Ticket::new(4, &["rhea"], true, true));
    let rep = r(&mut conn);
    assert_eq!(reason(&rep, "rhea"), Some(REASON_EXCLUSIVE_HELD));
    assert_eq!(rep.hosts["rhea"].ticket_seq, Some(4));
    // An unmapped exclusive ticket outranks everything, on every host.
    insert(&conn, &Ticket::new(5, &["seed-a"], false, true));
    let rep = r(&mut conn);
    for h in ALL_HOSTS {
        assert_eq!(reason(&rep, h), Some(REASON_UNMAPPED_EXCLUSIVE), "{h}");
        assert_eq!(rep.hosts[h].ticket_seq, Some(5), "{h}");
    }
    assert!(rep.hosts["rhea"].blocking_resources.contains(&"seed-a".to_string()));
    assert!(rep.hosts["rhea"].blocking_resources.contains(&"rhea".to_string()));
}

#[test]
fn oldest_ticket_wins_within_one_reason() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(21, &["sparks"], true, false));
    insert(&conn, &Ticket::new(20, &["sparks", "gpu1"], false, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep, "emu"), Some(REASON_SERVING_LOCK_HELD));
    assert_eq!(rep.hosts["emu"].ticket_seq, Some(21));
}

#[test]
fn unmapped_tickets_are_listed_and_only_exclusive_ones_block() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(30, &["seed-legacy", "build"], true, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert!(!rep.unmapped_exclusive);
    assert_eq!(rep.unmapped_tickets.len(), 1);
    let u = &rep.unmapped_tickets[0];
    assert_eq!((u.seq, u.state.as_str(), u.exclusive), (30, "held", false));
    assert_eq!(u.resources, vec!["seed-legacy".to_string()]);
    assert_eq!(u.holder.as_deref(), Some("claude"));
    assert!(rep.hosts.values().all(|h| !h.in_use));

    insert(&conn, &Ticket::new(31, &["seed-a"], false, true));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert!(rep.unmapped_exclusive);
    assert_eq!(rep.unmapped_tickets.iter().map(|t| t.seq).collect::<Vec<_>>(), vec![30, 31]);
    assert!(rep.hosts.values().all(|h| h.in_use && h.reason.as_deref() == Some(REASON_UNMAPPED_EXCLUSIVE)));
}

#[test]
fn lock_named_after_a_known_host_is_mapped() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    // `ostrich` is not a configured lock, but names a configured host.
    insert(&conn, &Ticket::new(40, &["ostrich"], true, true));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert!(!rep.unmapped_exclusive);
    assert!(rep.unmapped_tickets.is_empty());
    assert_eq!(reason(&rep, "ostrich"), Some(REASON_EXCLUSIVE_HELD));
    assert!(!rep.hosts["dodo"].in_use);
}

#[test]
fn ignore_ticket_and_ignore_job_skip_the_callers_own_lease() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(50, &["sparks"], true, false));
    insert(&conn, &Ticket::new(51, &["kakapo"], true, true));
    insert_job(&conn, 9001, "agy", 51);
    insert(&conn, &Ticket::new(52, &["seed-a"], true, true));

    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert!(rep.unmapped_exclusive);

    let rep = report(
        &ws,
        &mut conn,
        ExclusiveHostsOptions { ignore_tickets: vec![52], ignore_jobs: vec![] },
    );
    assert!(!rep.unmapped_exclusive);
    assert!(rep.unmapped_tickets.is_empty());
    assert_eq!(reason(&rep, "kakapo"), Some(REASON_EXCLUSIVE_HELD));
    assert_eq!(rep.hosts["kakapo"].holder.as_deref(), Some("agy job #9001"));
    assert_eq!(reason(&rep, "ostrich"), Some(REASON_SERVING_LOCK_HELD));

    let rep = report(
        &ws,
        &mut conn,
        ExclusiveHostsOptions { ignore_tickets: vec![52, 50], ignore_jobs: vec![9001] },
    );
    assert!(rep.hosts.values().all(|h| !h.in_use));

    // A job id that matches nothing ignores nothing.
    let rep = report(
        &ws,
        &mut conn,
        ExclusiveHostsOptions { ignore_tickets: vec![52], ignore_jobs: vec![1] },
    );
    assert!(rep.hosts["kakapo"].in_use);
}

#[test]
fn holder_is_sanitized_and_never_the_command() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    let long_owner = format!("wip\tcards\n{}", "x".repeat(200));
    let t = Ticket {
        owner: &long_owner,
        command: "docker run --env HF_TOKEN=hunter2 serve-secret",
        task: Some("glmf-serve-585 extra words"),
        ..Ticket::new(60, &["sparks"], true, false)
    };
    insert(&conn, &t);
    let t2 = Ticket {
        owner: "",
        command: "ssh moa rm -rf /secret-path",
        ..Ticket::new(61, &["moa"], true, true)
    };
    insert(&conn, &t2);
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    let h = rep.hosts["ostrich"].holder.clone().unwrap();
    assert!(h.chars().count() <= 80, "{h}");
    assert!(h.starts_with("wip cards xxx"), "{h}");
    assert!(!h.chars().any(char::is_control), "{h}");
    assert_eq!(rep.hosts["moa"].holder, None);
    let json = serde_json::to_string(&rep).unwrap();
    for leak in ["hunter2", "HF_TOKEN", "docker", "secret", "rm -rf"] {
        assert!(!json.contains(leak), "{leak} leaked: {json}");
    }

    // Peer + task slug when there is no job.
    let t3 = Ticket { owner: "codex", task: Some("kv-sweep-12 --flag"), ..Ticket::new(62, &["cassowary"], false, true) };
    insert(&conn, &t3);
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(rep.hosts["cassowary"].holder.as_deref(), Some("codex task kv-sweep-12"));
}

#[test]
fn dead_tickets_are_reaped_and_counted() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(70, &["kakapo"], true, true));
    conn.execute("UPDATE resource_tickets SET pid = 999999999, pid_start_ticks = 1 WHERE seq = 70", []).unwrap();
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(rep.reaped, 1);
    assert!(!rep.hosts["kakapo"].in_use);
}

#[test]
fn json_shape_matches_the_a10_contract() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    insert(&conn, &Ticket::new(80, &["sparks"], true, false));
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    let v = serde_json::to_value(&rep).unwrap();
    let mut top: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    top.sort();
    assert_eq!(top, ["generated_at", "hosts", "reaped", "schema", "unmapped_exclusive", "unmapped_tickets"]);
    assert_eq!(v["schema"], 1);
    assert!(v["generated_at"].as_str().unwrap().ends_with('Z'));
    let kiwi = v["hosts"]["kiwi"].as_object().unwrap();
    let mut keys: Vec<&str> = kiwi.keys().map(String::as_str).collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "blocking_resources", "capacity", "conflict_group", "holder", "host", "in_use", "is_local",
            "pressure_check", "reason", "shared_lock", "ticket_seq",
        ]
    );
    // Free hosts carry explicit nulls, not missing keys.
    assert!(v["hosts"]["raptor"]["reason"].is_null());
    assert!(v["hosts"]["raptor"]["conflict_group"].is_null());
    assert_eq!(v["hosts"]["kiwi"]["reason"], "serving_lock_held");
}


#[test]
fn swarm576_pr2_contract_host_projection_keeps_independent_fenced_holders() {
    use crate::resource::{HolderSummary, ResourceStatusEntry};

    let (_tmp, ws) = workspace(CLUSTER_TOML);
    // Inject a status snapshot rather than calling resource_status (which reaps).
    // One held shared Spark ticket carries only the existing fenced_job_id;
    // ignoring an independent caller's lease must not make that pool free.
    let holder = |seq, fence, job_id, exclusive| HolderSummary {
        seq,
        slots: vec![0],
        exclusive,
        is_gate: false,
        pid: 1,
        owner: "fixture".into(),
        owner_peer: None,
        job_id,
        job_host: None,
        command: "fixture".into(),
        granted_at: Some("2026-12-10T14:00:00Z".into()),
        release_by_epoch: None,
        fenced_job_id: fence,
        fence_reason: None,
        granted_resources: None,
        holder: LeaseHolderAttribution {
            kind: "unknown".into(),
            job_id: None,
            job_name: None,
            host: None,
            item_id: None,
            peer: None,
            task: None,
            branch: None,
            sha: None,
            source: "none".into(),
        },
    };
    let entry = |name: &str, host: &str, h: HolderSummary| ResourceStatusEntry {
        name: name.into(),
        host: host.into(),
        ssh_host: None,
        default_build_jobs: None,
        pressure_check: false,
        capacity: 1,
        held_slots: 1,
        description: "fixture".into(),
        holders: vec![h],
        queued: vec![],
        hol_blocked: None,
        drain_state: None,
        drain_reason: None,
        drained_by: None,
        drained_at: None,
    };
    let status = ResourceStatusReport {
        reaped: 0,
        pools_active: false,
        resources: vec![
            entry("sparks", "raptor", holder(1, Some(101), None, false)),
            entry("maxq", "maxq", holder(2, None, Some(202), true)),
        ],
        pools: vec![],
    };
    let project = |opts: &ExclusiveHostsOptions| {
        exclusive_hosts_from_status(&ws, &status, opts, "2026-12-10T14:00:00Z".into())
    };
    let rep = project(&ExclusiveHostsOptions::default());
    assert!(rep.hosts["maxq"].in_use);
    for opts in [
        ExclusiveHostsOptions { ignore_tickets: vec![2], ignore_jobs: vec![] },
        ExclusiveHostsOptions { ignore_tickets: vec![], ignore_jobs: vec![202] },
    ] {
        let rep = project(&opts);
        assert!(!rep.hosts["maxq"].in_use);
        for host in SPARKS {
            let h = &rep.hosts[host];
            assert!(h.in_use, "{host} still covered by the independent held ticket");
            assert_eq!(h.ticket_seq, Some(1));
            assert_eq!(h.reason.as_deref(), Some(REASON_SERVING_LOCK_HELD));
            assert_eq!(h.holder.as_deref(), Some("fixture job #101"));
        }
    }
    // The injected report is unchanged; a projection is never lease authority.
    assert!(project(&ExclusiveHostsOptions::default()).hosts["maxq"].in_use);
}

fn write_stub_launchers(root: &std::path::Path) {
    std::fs::create_dir_all(root.join("scripts/launch")).unwrap();
    std::fs::create_dir_all(root.join("scripts/bench")).unwrap();
    std::fs::write(root.join("run.sh"), "#!/bin/sh\n").unwrap();
    std::fs::write(root.join("scripts/launch/run-family.sh"), "#!/bin/sh\n").unwrap();
    std::fs::write(root.join("scripts/bench/golden-run.py"), "#!/usr/bin/env python3\n").unwrap();
}

#[test]
fn g7_sparks_serving_lock_narrows_to_explicit_subset_and_fails_closed_otherwise() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    write_stub_launchers(&ws.repo_root);
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    let run_sh = ws.repo_root.join("run.sh");
    let golden_py = ws.repo_root.join("scripts/bench/golden-run.py");

    // 1. Non-exclusive `sparks` ticket targeting only ostrich,dodo via verified `<repo>/run.sh` -> only ostrich & dodo in_use!
    let cmd1 = format!("SPARK_HOSTS=ostrich,dodo {} --config examples/configs/v41.config", run_sh.display());
    let mut t1 = Ticket::new(71, &["sparks"], true, false);
    t1.command = &cmd1;
    insert(&conn, &t1);
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep, "ostrich"), Some(REASON_SERVING_LOCK_HELD));
    assert_eq!(reason(&rep, "dodo"), Some(REASON_SERVING_LOCK_HELD));
    for idle in ["emu", "kiwi", "rhea", "moa"] {
        assert!(!rep.hosts[idle].in_use, "{idle} should be idle under 2-Spark SPARK_HOSTS=ostrich,dodo");
    }

    // 2. Verified `<repo>/scripts/bench/golden-run.py --spark-hosts emu,kiwi` narrows strictly to emu & kiwi.
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let cmd2 = format!("python3 {} --spark-hosts emu,kiwi --family glm5_flash", golden_py.display());
    let mut t2 = Ticket::new(72, &["sparks"], true, false);
    t2.command = &cmd2;
    insert(&conn, &t2);
    let rep2 = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep2, "emu"), Some(REASON_SERVING_LOCK_HELD));
    assert_eq!(reason(&rep2, "kiwi"), Some(REASON_SERVING_LOCK_HELD));
    for idle in ["ostrich", "dodo", "rhea", "moa"] {
        assert!(!rep2.hosts[idle].in_use, "{idle} should be idle under golden-run.py --spark-hosts emu,kiwi");
    }

    // 2b. Relative `./run.sh` on a bare ticket with NO job workdir fails closed to ALL 6 Sparks!
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let mut t2b = Ticket::new(720, &["sparks"], true, false);
    t2b.command = "SPARK_HOSTS=ostrich,dodo ./run.sh";
    insert(&conn, &t2b);
    let rep2b = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in SPARKS {
        assert_eq!(reason(&rep2b, h), Some(REASON_SERVING_LOCK_HELD), "{h} must fail closed for relative path with unknown workdir");
    }

    // 3. Dynamic variable `$SPARK_HOSTS` or unknown host fails closed to ALL 6 Sparks!
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let cmd3 = format!("SPARK_HOSTS=$TARGET_SPARKS {}", run_sh.display());
    let mut t3 = Ticket::new(73, &["sparks"], true, false);
    t3.command = &cmd3;
    insert(&conn, &t3);
    let rep3 = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in SPARKS {
        assert_eq!(reason(&rep3, h), Some(REASON_SERVING_LOCK_HELD), "{h} must fail closed on dynamic SPARK_HOSTS");
    }

    // 4. An explicit `--exclusive` ticket on `sparks` ALWAYS covers all 6 Sparks even if command names 2.
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let cmd4 = format!("SPARK_HOSTS=ostrich,dodo {}", run_sh.display());
    let mut t4 = Ticket::new(74, &["sparks"], true, true);
    t4.command = &cmd4;
    insert(&conn, &t4);
    let rep4 = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in SPARKS {
        assert_eq!(reason(&rep4, h), Some(REASON_EXCLUSIVE_HELD), "{h} must stay exclusive_held");
    }
}

#[test]
fn g7_shell_syntax_comments_echo_compound_and_quotes_fail_closed() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    write_stub_launchers(&ws.repo_root);
    let sparks: Vec<String> = SPARKS.iter().map(|s| s.to_string()).collect();
    let targets = |cmd: &str| {
        explicit_spark_targets_for_workspace(&ws, &[(cmd, Some(ws.repo_root.as_path()))], &sparks)
    };
    let repo_run = ws.repo_root.join("run.sh");
    let peer_main = ws.state_dir.join("peers/agy/main");
    let peer_main_run = peer_main.join("run.sh");
    let peer_task = ws.state_dir.join("peers/claude/tasks/golden-1");
    let peer_task_golden = peer_task.join("scripts/bench/golden-run.py");
    write_stub_launchers(&peer_main);
    write_stub_launchers(&peer_task);
    // Create a symlink-escape launcher inside a trusted peer workdir pointing outside the repo tree.
    let outside_evil = _tmp.path().join("evil-launcher.sh");
    std::fs::write(&outside_evil, "#!/bin/sh\n").unwrap();
    let symlink_workdir = ws.state_dir.join("peers/codex/main");
    let symlink_run = symlink_workdir.join("run.sh");
    std::fs::create_dir_all(&symlink_workdir).unwrap();
    std::os::unix::fs::symlink(&outside_evil, &symlink_run).unwrap();
    let missing_workdir = ws.state_dir.join("peers/codex/tasks/missing");
    let missing_trusted_run = missing_workdir.join("run.sh");

    // Valid unambiguous single simple commands on verified launchers narrow accurately.
    assert_eq!(targets("SPARK_HOSTS=ostrich ./run.sh"), Some(vec!["ostrich".into()]));
    assert_eq!(targets("SPARK_HOSTS=\"ostrich,dodo\" ./run.sh"), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets("SPARK_HOSTS='ostrich,dodo' ./run.sh"), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets("env SPARK_HOSTS=ostrich ./run.sh"), Some(vec!["ostrich".into()]));
    assert_eq!(targets(&format!("env 'SPARK_HOSTS=ostrich,dodo' {}", repo_run.display())), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets(&format!("SPARK_HOSTS=ostrich {}", peer_main_run.display())), Some(vec!["ostrich".into()]));
    assert_eq!(targets("env -i SPARK_HOSTS=ostrich ./run.sh"), Some(vec!["ostrich".into()]));
    assert_eq!(targets("SPARK_HOSTS=emu scripts/launch/run-family.sh --family qwen4"), Some(vec!["emu".into()]));
    assert_eq!(targets("bash scripts/launch/run-family.sh --set SPARK_HOSTS=kiwi"), Some(vec!["kiwi".into()]));
    assert_eq!(targets("./run.sh --set SPARK_HOSTS=ostrich,dodo --set CONCURRENCY=4"), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets("SPARK_COUNT=2 SPARK_HOSTS=ostrich,dodo ./run.sh"), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets("python3 -u scripts/bench/golden-run.py --spark-hosts ostrich,dodo"), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets("python3 ./scripts/bench/golden-run.py --spark-hosts='ostrich,dodo'"), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets(&format!("python3 {} '--spark-hosts=ostrich,dodo'", peer_task_golden.display())), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(targets("./scripts/bench/golden-run.py --spark-hosts 'emu,kiwi' --family qwen4"), Some(vec!["emu".into(), "kiwi".into()]));
    assert_eq!(targets("SPARK_HOSTS=ostrich ./run.sh # trailing comment"), Some(vec!["ostrich".into()]));
    assert_eq!(targets("SPARK_HOSTS=tj@ostrich:8080 ./run.sh"), Some(vec!["ostrich".into()]));

    // Unverified arbitrary scripts/binaries, bare PATH lookup, untrusted absolute paths,
    // mismatched env/flag mechanisms, comments, utilities, shell/inline-code wrappers,
    // compound chains, and ambiguous quoting MUST fail closed.
    let fail_closed_cases = [
        // Bare PATH lookup & untrusted absolute paths (OCR #3640 finding!)
        "SPARK_HOSTS=ostrich run.sh",
        "env SPARK_HOSTS=ostrich run.sh",
        "bash run.sh --set SPARK_HOSTS=ostrich",
        "SPARK_HOSTS=ostrich /tmp/evil/run.sh",
        "SPARK_HOSTS=ostrich /srv/cuteafd/run.sh",
        "SPARK_HOSTS=ostrich /usr/local/bin/run.sh",
        "SPARK_HOSTS=ostrich /tmp/evil/scripts/launch/run-family.sh",
        "python3 /tmp/evil/scripts/bench/golden-run.py --spark-hosts ostrich",
        "env -C /tmp/evil SPARK_HOSTS=ostrich ./run.sh",
        "env --chdir=/tmp/evil SPARK_HOSTS=ostrich ./run.sh",
        // Unverified / arbitrary scripts & binaries (OCR #3638 finding!)
        "python3 ./script.py --spark-hosts ostrich",
        "python3 ./script.py --sparks ostrich",
        "python3 scripts/bench/card.py --sparks emu,kiwi --rows 64",
        "SPARK_HOSTS=ostrich,dodo ./scripts/bench/run-2spark.sh",
        "bash ./scripts/bench/arbitrary.sh --spark-hosts ostrich",
        "bash scripts/build/build-dev-images.sh --spark-hosts ostrich,dodo",
        "cuteafd --spark-hosts ostrich",
        "SPARK_HOSTS=ostrich cuteafd-daemon",
        "SPARK_HOSTS=ostrich ./scripts/other/run.sh",
        "SPARK_HOSTS=ostrich ../run.sh",
        "python3 scripts/bench/../bench/golden-run.py --spark-hosts ostrich",
        // Mismatched launcher mechanism (golden-run ignores SPARK_HOSTS env; run.sh ignores --spark-hosts / EXPERT_HOSTS)
        "SPARK_HOSTS=ostrich python3 scripts/bench/golden-run.py --family glm5",
        "python3 scripts/bench/golden-run.py --sparks ostrich",
        "python3 scripts/bench/golden-run.py --spark-hosts ostrich --spark-hosts dodo",
        "./run.sh --spark-hosts ostrich",
        "./run.sh --sparks ostrich",
        "EXPERT_HOSTS=emu ./run.sh",
        "CUTEAFD_SPARK_HOSTS=kiwi ./run.sh",
        "SPARK_HOSTS=ostrich ./run.sh --set SPARK_HOSTS=dodo",
        "SPARK_HOSTS=ostrich ./run.sh --set SPARK_HOSTS=",
        "./run.sh --set SPARK_HOSTS=ostrich --set SPARK_HOSTS=dodo",
        "./run.sh --set SPARK_HOSTS=ostrich --set SPARK_COUNT=2",
        "python3 ./run.sh --spark-hosts ostrich",
        "bash scripts/bench/golden-run.py --spark-hosts ostrich",
        // Comments
        "./run.sh # SPARK_HOSTS=ostrich",
        "./run.sh # --spark-hosts ostrich",
        "# SPARK_HOSTS=ostrich",
        "SPARK_HOSTS=ostrich # ./run.sh",
        "# comment\nSPARK_HOSTS=ostrich ./run.sh",
        // Echo / printf / non-launcher text utilities
        "echo SPARK_HOSTS=ostrich",
        "echo --sparks ostrich",
        "/bin/echo --spark-hosts ostrich",
        "SPARK_HOSTS=ostrich echo hi",
        "printf 'SPARK_HOSTS=ostrich\\n'",
        "rg --sparks ostrich",
        // Inline code / shell wrappers
        "python -c '... SPARK_HOSTS=ostrich ...'",
        "python3 -c 'print(\"--sparks ostrich\")'",
        "SPARK_HOSTS=ostrich python3 -c 'import os; os.environ.pop(\"SPARK_HOSTS\")'",
        "python3 -m some_mod --sparks ostrich",
        "bash -c 'SPARK_HOSTS=ostrich ./run.sh'",
        "sh -c 'SPARK_HOSTS=ostrich ./run.sh'",
        "SPARK_HOSTS=ostrich bash -lc 'unset SPARK_HOSTS; ./run.sh'",
        // Compound / chained / piped / subshell / redirection / expansion (single simple command only!)
        "SPARK_HOSTS=ostrich,dodo ./run.sh && ./serve-max.sh",
        "SPARK_HOSTS=ostrich ./run.sh && SPARK_HOSTS=dodo ./run.sh",
        "python3 scripts/bench/golden-run.py --spark-hosts ostrich; ./scripts/launch/run-family.sh",
        "SPARK_HOSTS=ostrich ./run.sh; SPARK_HOSTS=dodo ./run.sh",
        "SPARK_HOSTS=ostrich ./run.sh | tee /tmp/out.log",
        "SPARK_HOSTS=ostrich ./run.sh || ./fallback.sh",
        "SPARK_HOSTS=ostrich ./run.sh &",
        "(SPARK_HOSTS=ostrich ./run.sh)",
        "SPARK_HOSTS=ostrich ./run.sh $(echo hi)",
        "SPARK_HOSTS=ostrich ./run.sh `echo hi`",
        "SPARK_HOSTS=ostrich ./run.sh > /tmp/out.log",
        "SPARK_HOSTS=ostrich ./run.sh\n./run.sh",
        "SPARK_HOSTS=$TARGET ./run.sh",
        "SPARK_HOSTS=\"$TARGET\" ./run.sh",
        // Quoted / positional / option-boundary / env-unset / malformed values
        "'SPARK_HOSTS=ostrich' ./run.sh",
        "./run.sh SPARK_HOSTS=ostrich",
        "./run.sh \"SPARK_HOSTS=ostrich\"",
        "./run.sh 'SPARK_HOSTS=ostrich'",
        "python3 scripts/bench/golden-run.py \"--spark-hosts=ostrich\"",
        "python3 scripts/bench/golden-run.py '--spark-hosts=ostrich'",
        "python3 scripts/bench/golden-run.py -- --spark-hosts ostrich",
        "python3 scripts/bench/golden-run.py --spark-hosts ostrich -- --spark-hosts dodo",
        "SPARK_HOSTS=ostrich ./run.sh -- --set SPARK_HOSTS=dodo",
        "SPARK_HOSTS=ostrich env -i ./run.sh",
        "SPARK_HOSTS=ostrich env -u SPARK_HOSTS ./run.sh",
        "SPARK_HOSTS=ostrich env --unset=SPARK_HOSTS ./run.sh",
        "env -S 'SPARK_HOSTS=ostrich ./run.sh'",
        "SPARK_HOSTS=ostrich",
        "SPARK_COUNT=4 SPARK_HOSTS=ostrich,dodo ./run.sh",
        "SPARK_HOSTS=ostrich,,dodo ./run.sh",
        "SPARK_HOSTS=ostrich,unknown ./run.sh",
        "SPARK_HOSTS=ostrich ./run.sh --spark-hosts all",
        "SPARK_HOSTS=\"ostrich ./run.sh",
        "SPARK_HOSTS=ostrich,dodo,emu,kiwi,rhea,moa ./run.sh",
    ];
    for cmd in fail_closed_cases {
        assert_eq!(targets(cmd), None, "must fail closed to all Sparks: {cmd}");
    }
    // Symlink-escaping launcher and missing absolute launcher inside a trusted prefix MUST fail closed.
    assert_eq!(targets(&format!("SPARK_HOSTS=ostrich {}", symlink_run.display())), None);
    assert_eq!(targets(&format!("SPARK_HOSTS=ostrich {}", missing_trusted_run.display())), None);
    // Relative `./run.sh` MUST be verified against its ACTUAL workdir:
    // - symlink-escaping `./run.sh` inside `peers/codex/main` fails closed even though repo_root/run.sh is valid!
    // - missing `./run.sh` inside `peers/codex/tasks/missing` fails closed!
    // - unknown workdir (`None`) with relative `./run.sh` fails closed!
    assert_eq!(
        explicit_spark_targets_for_workspace(&ws, &[("SPARK_HOSTS=ostrich ./run.sh", Some(symlink_workdir.as_path()))], &sparks),
        None
    );
    assert_eq!(
        explicit_spark_targets_for_workspace(&ws, &[("SPARK_HOSTS=ostrich ./run.sh", Some(missing_workdir.as_path()))], &sparks),
        None
    );
    assert_eq!(
        explicit_spark_targets_for_workspace(&ws, &[("SPARK_HOSTS=ostrich ./run.sh", None)], &sparks),
        None
    );
    // Relative `./run.sh` inside a valid peer workdir (`peers/agy/main`) succeeds!
    assert_eq!(
        explicit_spark_targets_for_workspace(&ws, &[("SPARK_HOSTS=ostrich ./run.sh", Some(peer_main.as_path()))], &sparks),
        Some(vec!["ostrich".into()])
    );
}

#[test]
fn g7_multi_source_ticket_and_job_commands_fail_closed_on_any_opaque_source() {
    let (_tmp, ws) = workspace(CLUSTER_TOML);
    write_stub_launchers(&ws.repo_root);
    let sparks: Vec<String> = SPARKS.iter().map(|s| s.to_string()).collect();
    let eval = |cmds: &[&str]| {
        let v: Vec<(&str, Option<&std::path::Path>)> =
            cmds.iter().map(|s| (*s, Some(ws.repo_root.as_path()))).collect();
        explicit_spark_targets_for_workspace(&ws, &v, &sparks)
    };

    // (a) ticket explicit + job opaque -> fail closed
    assert_eq!(eval(&["SPARK_HOSTS=ostrich,dodo ./run.sh", "./scripts/bench/all-sparks.sh"]), None);
    // (b) ticket opaque + job explicit -> fail closed
    assert_eq!(eval(&["peerswarm resource hold", "SPARK_HOSTS=ostrich,dodo ./run.sh"]), None);
    // (c) one empty + one explicit -> narrows cleanly
    assert_eq!(eval(&["", "SPARK_HOSTS=ostrich,dodo ./run.sh"]), Some(vec!["ostrich".into(), "dodo".into()]));
    assert_eq!(eval(&["SPARK_HOSTS=ostrich,dodo ./run.sh", "   "]), Some(vec!["ostrich".into(), "dodo".into()]));
    // (d) both explicit -> union without dropping any host (and fails closed if union covers all)
    assert_eq!(
        eval(&["env SPARK_HOSTS=ostrich,dodo ./run.sh", "env 'SPARK_HOSTS=ostrich,dodo' ./run.sh"]),
        Some(vec!["ostrich".into(), "dodo".into()])
    );
    assert_eq!(
        eval(&["SPARK_HOSTS=ostrich,dodo ./run.sh", "SPARK_HOSTS=dodo,emu ./run.sh"]),
        Some(vec!["ostrich".into(), "dodo".into(), "emu".into()])
    );
    assert_eq!(
        eval(&["SPARK_HOSTS=ostrich,dodo,emu ./run.sh", "SPARK_HOSTS=kiwi,rhea,moa ./run.sh"]),
        None
    );

    // End-to-end DB verification with `resource_tickets` + linked `jobs` rows.
    let mut conn = crate::db::open_workspace_db(&ws).unwrap();
    let repo_wd = ws.repo_root.display().to_string();
    let insert_job_cmd = |conn: &Connection, id: i64, ticket_seq: i64, cmd: &str| {
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, host, peer_id, workdir, command, log_path, exit_file,
                started_at, status, ticket_seq)
             VALUES (?1, 'g7fixture', ?2, 'local', 'claude', ?3, ?4, 'log', 'exit',
                '2026-12-10T14:00:00Z', 'running', ?5)",
            params![id, format!("peerswarm-job-g7-{id}.service"), repo_wd, cmd, ticket_seq],
        )
        .unwrap();
    };

    // (a) DB: ticket explicit + job opaque -> all 6 Sparks in_use!
    let mut t1 = Ticket::new(81, &["sparks"], true, false);
    t1.command = "SPARK_HOSTS=ostrich,dodo ./run.sh";
    t1.job_id = Some(8101);
    insert(&conn, &t1);
    insert_job_cmd(&conn, 8101, 81, "./scripts/bench/all-sparks.sh");
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in SPARKS {
        assert_eq!(reason(&rep, h), Some(REASON_SERVING_LOCK_HELD), "ticket explicit + job opaque must fail closed on {h}");
    }

    // (b) DB: ticket opaque + job explicit -> all 6 Sparks in_use!
    conn.execute("DELETE FROM jobs", []).unwrap();
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let mut t2 = Ticket::new(82, &["sparks"], true, false);
    t2.command = "peerswarm resource hold";
    t2.job_id = Some(8201);
    insert(&conn, &t2);
    insert_job_cmd(&conn, 8201, 82, "SPARK_HOSTS=ostrich,dodo ./run.sh");
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in SPARKS {
        assert_eq!(reason(&rep, h), Some(REASON_SERVING_LOCK_HELD), "ticket opaque + job explicit must fail closed on {h}");
    }

    // (c) DB: empty ticket command + explicit job command -> narrows cleanly!
    conn.execute("DELETE FROM jobs", []).unwrap();
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let mut t3 = Ticket::new(83, &["sparks"], true, false);
    t3.command = "";
    t3.job_id = Some(8301);
    insert(&conn, &t3);
    insert_job_cmd(&conn, 8301, 83, "env 'SPARK_HOSTS=ostrich,dodo' ./run.sh");
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    assert_eq!(reason(&rep, "ostrich"), Some(REASON_SERVING_LOCK_HELD));
    assert_eq!(reason(&rep, "dodo"), Some(REASON_SERVING_LOCK_HELD));
    for idle in ["emu", "kiwi", "rhea", "moa"] {
        assert!(!rep.hosts[idle].in_use, "{idle} should be idle when empty ticket + explicit job");
    }

    // (d) DB: both explicit with overlapping subsets -> union (ostrich, dodo, emu), others idle!
    conn.execute("DELETE FROM jobs", []).unwrap();
    conn.execute("DELETE FROM resource_tickets", []).unwrap();
    let mut t4 = Ticket::new(84, &["sparks"], true, false);
    t4.command = "SPARK_HOSTS=ostrich,dodo ./run.sh";
    t4.job_id = Some(8401);
    insert(&conn, &t4);
    insert_job_cmd(&conn, 8401, 84, "SPARK_HOSTS=dodo,emu ./run.sh");
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for busy in ["ostrich", "dodo", "emu"] {
        assert_eq!(reason(&rep, busy), Some(REASON_SERVING_LOCK_HELD), "{busy} must be in_use in union");
    }
    for idle in ["kiwi", "rhea", "moa"] {
        assert!(!rep.hosts[idle].in_use, "{idle} should be idle outside union");
    }

    // (e) DB: ticket references a missing job row -> fail closed to all 6 Sparks!
    conn.execute("DELETE FROM jobs", []).unwrap();
    let rep = report(&ws, &mut conn, ExclusiveHostsOptions::default());
    for h in SPARKS {
        assert_eq!(reason(&rep, h), Some(REASON_SERVING_LOCK_HELD), "missing linked job must fail closed on {h}");
    }

    // (f) Without DB access (`exclusive_hosts_from_status`), a ticket with a linked job fails closed!
    insert_job_cmd(&conn, 8401, 84, "SPARK_HOSTS=dodo,emu ./run.sh");
    let status = resource_status(&ws, &mut conn).unwrap();
    let no_db = exclusive_hosts_from_status(&ws, &status, &ExclusiveHostsOptions::default(), "2026-12-10T14:00:00Z".into());
    for h in SPARKS {
        assert_eq!(reason(&no_db, h), Some(REASON_SERVING_LOCK_HELD), "no-DB projection must fail closed with linked job on {h}");
    }
    let with_db = exclusive_hosts_from_status_with_conn(&ws, &conn, &status, &ExclusiveHostsOptions::default(), "2026-12-10T14:00:00Z".into());
    for busy in ["ostrich", "dodo", "emu"] {
        assert_eq!(reason(&with_db, busy), Some(REASON_SERVING_LOCK_HELD));
    }
    for idle in ["kiwi", "rhea", "moa"] {
        assert!(!with_db.hosts[idle].in_use);
    }

    // (g) DB: linked job with untrusted, relative `.`, blank workdir, or non-local host fails closed!
    for (label, sql) in [
        ("untrusted workdir", "UPDATE jobs SET host = 'local', workdir = '/tmp/evil' WHERE id = 8401"),
        ("relative dot workdir", "UPDATE jobs SET host = 'local', workdir = '.' WHERE id = 8401"),
        ("blank workdir", "UPDATE jobs SET host = 'local', workdir = '   ' WHERE id = 8401"),
        ("remote host", "UPDATE jobs SET host = 'ostrich', workdir = ?1 WHERE id = 8401"),
    ] {
        if sql.contains("?1") {
            conn.execute(sql, params![&repo_wd]).unwrap();
        } else {
            conn.execute(sql, []).unwrap();
        }
        let rep_bad = report(&ws, &mut conn, ExclusiveHostsOptions::default());
        for h in SPARKS {
            assert_eq!(reason(&rep_bad, h), Some(REASON_SERVING_LOCK_HELD), "{label} must fail closed on {h}");
        }
    }
}
