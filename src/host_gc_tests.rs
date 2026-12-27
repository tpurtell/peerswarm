use super::*;

/// A fake engine (`[gc] fleet_command`): logs its argv, then writes a schema-1 report for `--hosts`
/// to `--plan-out`, echoing what it was asked for as the engine does, and exits as the engine does.
/// A file `st-<host>-<class>-<plan|apply>` beside it sets that run's status (`noreport`: exit 2 and
/// write nothing), `sr-...` its skip reason, and `bad-...` one wrong thing about its report
/// (`host`, `mode`, `stale`, `plan`, `session`) or its exit (`exit`).
const FAKE_ENGINE: &str = r#"#!/bin/sh
D=$(dirname "$0")
printf '%s\n' "$*" >> "$D/calls.log"
[ -n "$CACHE_GC_REQUIRED_LOCKS" ] && printf '%s %s\n' "$CACHE_GC_REQUIRED_LOCKS" "$*" >> "$D/required.log"
H=; C=; M=; OUT=; NK=false; AGE=0; ACT=; SES=; PIN=; AB=null
while [ $# -gt 0 ]; do
  case "$1" in
    --hosts) H=$2; shift 2;;
    --class) C=$2; shift 2;;
    --plan) M=plan; shift;;
    --apply) M=apply; shift;;
    --plan-out) OUT=$2; shift 2;;
    --plan-in) PIN=$2; shift 2;;
    --no-kache) NK=true; shift;;
    --older-than-hours) AGE=$2; shift 2;;
    --actor) ACT=$2; shift 2;;
    --session) SES=$2; shift 2;;
    --allow-busy) AB=true; shift;;
    *) shift;;
  esac
done
# As the engine does: a run while busy takes no lease, so it cannot be held to a lock set.
if [ "$AB" = true ] && [ -n "$CACHE_GC_REQUIRED_LOCKS" ]; then echo allow_busy_conflicts_required_locks >&2; exit 2; fi
[ -f "$D/sleep-$H-$C-$M" ] && sleep "$(cat "$D/sleep-$H-$C-$M")"
[ -f "$D/cfgerr-$H-$C-$M" ] && { echo "cache-gc: config error: --plan-in allow_busy does not match" >&2; exit 2; }
HL='{"lock":"x","ticket_seq":4}'; [ "$AB" = true ] && HL='{"skipped_allow_busy":true}'
S=ok; [ -f "$D/st-$H-$C-$M" ] && S=$(cat "$D/st-$H-$C-$M")
R=; [ -f "$D/sr-$H-$C-$M" ] && R=$(cat "$D/sr-$H-$C-$M")
B=; [ -f "$D/bad-$H-$C-$M" ] && B=$(cat "$D/bad-$H-$C-$M")
[ "$S" = noreport ] && exit 2
if [ "$M" = plan ]; then L=candidates; else L=removed; fi
TB=1000
# empty-<host>-<class>-<mode>: nothing found; a skipped or busy removal lists nothing either.
if [ -f "$D/empty-$H-$C-$M" ] || { [ "$M" = apply ] && { [ "$S" = skipped ] || [ "$S" = lock_busy ]; }; }; then L=none; TB=0; fi
T=$(date -u +%Y-%m-%dT%H:%M:%SZ); RH=$H; RM=$M; PJ=null
[ -n "$PIN" ] && PJ="\"$PIN\""
case "$B" in
  host) RH=elsewhere;; mode) RM=other;; stale) T=2001-01-01T00:00:00Z;; plan) PJ='"/tmp/another-plan.json"';; session) SES=ui-ffffffffffffffff;;
  busy) if [ "$AB" = true ]; then AB=false; else AB=true; fi;;
esac
SJ=null; [ -n "$SES" ] && SJ="\"$SES\""
printf '{"schema":1,"allow_busy":%s,"mode":"%s","cleanup_class":"%s","class":"%s","no_kache":%s,"older_than_hours":%s,"actor":"%s","session":%s,"hosts_requested":["%s"],"plan_in":%s,"generated_at_utc":"%s","peerswarm_db":"/home/someone/x/peerswarm.db","hosts":[{"host":"%s","host_lease":%s,"status":"%s","skip_reason":"%s","detail":"ticket #4 command=/home/someone/secret run","docker_present":true,"applicable_classes":["scraps","build-caches"],"present_build_caches":["kache/aarch64","sccache","jit"],"%s":[{"kind":"build_dir","cleanup_class":"%s","target":"/home/someone/Developer/x/peerswarm.state/caches/builds/wip-%s","rel":"builds/wip-%s","bytes":1000,"age_hours":5,"command":"rm -rf secret","meta":{"cwd":"/home/someone"}},{"kind":"wip_container","cleanup_class":"scraps","target":"wip-c1","bytes":0,"argv":["docker","rm"]}],"kept":[{"kind":"build_dir","reasons":["active job #7"],"reason_keys":["active_peerswarm_job"]},{"reason_keys":["Bad Key!"]}],"errors":[],"warnings":[],"totals":{"reclaimable_containers":1,"reclaimable_paths":1,"reclaimable_bytes":%s,"reclaimed_bytes_allocated":%s}}]}\n' "$AB" "$RM" "$C" "$C" "$NK" "$AGE" "$ACT" "$SJ" "$H" "$PJ" "$T" "$RH" "$HL" "$S" "$R" "$L" "$C" "$H" "$H" "$TB" "$TB" > "$OUT"
[ "$B" = exit ] && exit 1
case "$S" in ok|skipped|lock_busy) exit 0;; apply_timeout_deletions_unknown) exit 2;; *) exit 1;; esac
"#;

const SPARKS: [&str; 3] = ["ostrich", "dodo", "emu"];

/// The locks a cleanup reserves: this host's build lock, a lock per remote host, the Sparks' shared one.
const LOCKS: &str = "\n[resources.definitions.build]\ncapacity = 5\n\n[resources.definitions.maxq]\ncapacity = 1\nssh_host = \"maxq\"\n\n[resources.definitions.kakapo]\ncapacity = 3\nssh_host = \"kakapo\"\n\n[resources.definitions.sparks]\ncapacity = 1\nhosts = [\"ostrich\", \"dodo\", \"emu\"]\n";

fn scratch(fleet: bool) -> (tempfile::TempDir, Workspace, Connection) {
    scratch_with(fleet, LOCKS)
}

fn scratch_with(fleet: bool, locks: &str) -> (tempfile::TempDir, Workspace, Connection) {
    let hosts: Vec<(&str, &str)> = ["maxq", "kakapo", "ostrich", "dodo", "emu"].iter().map(|h| (*h, "build")).collect();
    scratch_hosts(fleet, &hosts, locks)
}

fn scratch_hosts(fleet: bool, remote: &[(&str, &str)], locks: &str) -> (tempfile::TempDir, Workspace, Connection) {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::create_dir_all(repo.join("scripts")).unwrap();
    let engine = repo.join("scripts").join("fake-gc");
    std::fs::write(&engine, FAKE_ENGINE).unwrap();
    std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
    let gc_cfg = if fleet { "\n[gc]\nfleet_command = \"scripts/fake-gc\"\n" } else { "" };
    let hosts: String = remote.iter().map(|(h, role)| format!("\n[[remote_hosts]]\nhost = \"{h}\"\nrole = \"{role}\"\n")).collect();
    std::fs::write(
        repo.join("peerswarm.toml"),
        format!("[project]\nname = \"host585\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n{gc_cfg}{hosts}{locks}"),
    )
    .unwrap();
    let ws = Workspace::load_from_root(repo).unwrap();
    let conn = crate::db::open_workspace_db(&ws).unwrap();
    (tmp, ws, conn)
}

fn free_map(ws: &Workspace) -> InUseMap {
    fleet_hosts(ws)
        .into_iter()
        .map(|h| {
            let group = SPARKS.contains(&h.as_str()).then(|| "sparks".to_string());
            (h, HostUse { group, ..Default::default() })
        })
        .collect()
}

fn with_used(ws: &Workspace, host: &str, reason: &str) -> InUseMap {
    let mut m = free_map(ws);
    let e = m.get_mut(host).unwrap();
    e.in_use = true;
    e.reason = Some(reason.into());
    e.holder = Some("claude job #10290".into());
    m
}

fn add_job(conn: &Connection, name: &str, status: &str) -> i64 {
    conn.execute(
        "INSERT INTO jobs (name, unit_name, workdir, command, log_path, exit_file, status, started_at, exec_mode)
         VALUES (?1, ?1 || '-' || abs(random()), '.', 'true', 'log', 'exit', ?2, ?3, 'local')",
        params![name, status, now_iso()],
    )
    .unwrap();
    conn.last_insert_rowid()
}

type Calls = Vec<(String, Vec<String>, u64)>;

fn engine(ws: &Workspace) -> Engine {
    Engine { program: fleet_program(ws).ok(), peerswarm: None, probes: gc::Probes { systemctl: "true".into(), docker: "true".into(), gh: "true".into() }, check_hand_over: false }
}

fn actor(ws: &Workspace) -> gc::Actor {
    gc::Actor::new(ws, "operator-ui", Some(SESSION.into())).unwrap()
}

fn engine_log(ws: &Workspace) -> String {
    std::fs::read_to_string(ws.repo_root.join("scripts").join("calls.log")).unwrap_or_default()
}

fn set_status(ws: &Workspace, host: &str, class: &str, mode: &str, status: &str, reason: Option<&str>) {
    std::fs::write(ws.repo_root.join("scripts").join(format!("st-{host}-{class}-{mode}")), status).unwrap();
    if let Some(r) = reason {
        std::fs::write(ws.repo_root.join("scripts").join(format!("sr-{host}-{class}-{mode}")), r).unwrap();
    }
}

const SESSION: &str = "ui-0123456789abcdef";

/// What the server records for one cleanup before its job runs (one host, or a group in order),
/// with the job row; returns the job's arguments as `gc --apply` would build them.
fn launched(ws: &Workspace, conn: &Connection, hosts: &[&str], kinds: &[&str], rid: &str, group: bool) -> ApplyArgs {
    let name = if group { format!("host-gc-apply-group-sparks-{rid}") } else { format!("host-gc-apply-{}-{rid}", slug(hosts[0])) };
    let job = add_job(conn, &name, "running");
    // The launcher records the job's process: here, this test process stands for it.
    let me = std::process::id() as i64;
    let ticks = crate::proc_util::read_proc_stat(me).unwrap().start_ticks;
    conn.execute("UPDATE jobs SET pid = ?1, pid_start_ticks = ?2 WHERE id = ?3", params![me, ticks, job]).unwrap();
    let unit: String = conn.query_row("SELECT unit_name FROM jobs WHERE id = ?1", params![job], |r| r.get(0)).unwrap();
    let kinds: Vec<String> = kinds.iter().map(|k| k.to_string()).collect();
    for h in hosts {
        let mine: Vec<String> = host_kinds(ws, h).keys.into_iter().filter(|k| kinds.contains(k)).collect();
        let mut m = meta_for(h, rid, &name, &mine, 3, None, group.then_some("sparks"), Some(SESSION), 3600, false);
        m.state = "launched".into();
        m.job_id = Some(job);
        write_json(&meta_path(ws, h, rid), &m).unwrap();
    }
    ApplyArgs { hosts: hosts.iter().map(|h| h.to_string()).collect(), kinds, older_than_hours: 3, request_id: rid.into(), actor: actor(ws), job_id: job, unit: Some(unit), allow_busy: false }
}

fn held_tickets(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM resource_tickets WHERE state IN ('held', 'queued')", [], |r| r.get(0)).unwrap()
}

fn keys(v: &[Value]) -> Vec<String> {
    v.iter().map(|k| k["key"].as_str().unwrap().to_string()).collect()
}

#[test]
fn every_host_lists_its_kinds_and_build_caches_always_ask_first() {
    let (_tmp, ws, _conn) = scratch(true);
    let local = local_host(&ws);
    std::fs::create_dir_all(ws.caches_dir.join("sccache")).unwrap();
    let k = host_kinds(&ws, &local);
    assert_eq!(keys(&k.kinds), ["scraps", "builds", "worktrees", "task-caches", "tmp", "docker", "kache", "build_caches"]);
    for v in &k.kinds {
        assert_eq!(v["confirm"].as_bool(), Some(v["scope"] == "build_caches"), "{v}");
    }
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "kache").unwrap()["confirm"], true, "TJ #207: kache asks first");
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "docker").unwrap()["confirm"], false, "G4: age-gated docker scope does not require build_caches confirm");
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "build_caches").unwrap()["stores"], json!(["sccache"]));
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "scraps").unwrap()["label"], "Containers and build leftovers");
    // A host not looked at yet lists all remote kinds and names no stores.
    let m = host_kinds(&ws, "maxq");
    assert_eq!(
        (keys(&m.kinds), m.probed, m.kinds.iter().find(|v| v["key"] == "build_caches").unwrap()["stores"].clone()),
        (vec!["scraps".to_string(), "docker".into(), "build_caches".into()], false, Value::Null)
    );
    // After a report, its own classes and stores.
    write_json(&classes_path(&ws, "kakapo"), &json!({ "applicable_classes": ["scraps"], "present_build_caches": [] })).unwrap();
    let kk = host_kinds(&ws, "kakapo");
    assert_eq!((keys(&kk.kinds), kk.probed, kk.scopes()), (vec!["scraps".to_string()], true, vec!["scraps"]));
    write_json(&classes_path(&ws, "kakapo"), &json!({ "applicable_classes": ["scraps"], "present_build_caches": [], "docker_present": true })).unwrap();
    let kk_dk = host_kinds(&ws, "kakapo");
    assert_eq!((keys(&kk_dk.kinds), kk_dk.probed, kk_dk.scopes()), (vec!["scraps".to_string(), "docker".into()], true, vec!["scraps", "docker"]));
    // No engine configured: other hosts list nothing, this one only its own kinds.
    let (_t2, ws2, _c2) = scratch(false);
    assert!(host_kinds(&ws2, "maxq").kinds.is_empty());
    assert_eq!(keys(&host_kinds(&ws2, &local_host(&ws2)).kinds), ["builds", "worktrees", "task-caches", "tmp", "kache"]);
}

#[test]
fn steps_run_scraps_first_and_kache_last_with_summed_budgets() {
    let all: Vec<String> = ["kache", "build_caches", "tmp", "scraps", "builds"].iter().map(|s| s.to_string()).collect();
    let s = steps(true, &all);
    assert_eq!(s.iter().map(|x| x.key).collect::<Vec<_>>(), ["engine_scraps", "native_scraps", "engine_build_caches", "native_kache"]);
    assert_eq!(host_max_run(&s), 2 * ENGINE_STEP_SECS + 2 * NATIVE_STEP_SECS + RUN_SLACK_SECS);
    assert_eq!(host_max_run(&steps(false, &["scraps".into()])), ENGINE_STEP_SECS + RUN_SLACK_SECS);
    assert_eq!(host_max_run(&steps(false, &["scraps".into(), "build_caches".into()])), 2 * ENGINE_STEP_SECS + RUN_SLACK_SECS);
    assert!(steps(false, &["kache".into(), "tmp".into()]).is_empty(), "another host has no native steps");
    // A body without a build-cache kind never yields a build-cache step.
    assert!(steps(true, &["scraps".into(), "tmp".into()]).iter().all(|x| x.scope == "scraps"));
}

#[test]
fn the_engine_path_must_stay_inside_the_repository() {
    let (_tmp, mut ws, _conn) = scratch(true);
    assert!(fleet_program(&ws).unwrap().ends_with("/scripts/fake-gc"));
    std::os::unix::fs::symlink("/bin/sh", ws.repo_root.join("scripts").join("out")).unwrap();
    for bad in ["", "../repo/scripts/fake-gc", "/bin/sh", "./scripts/fake-gc", "scripts/out", "scripts/missing", "scripts"] {
        ws.config.gc.fleet_command = bad.into();
        let (status, v) = fleet_program(&ws).unwrap_err();
        assert_eq!((status, v["code"].as_str()), (503, Some("fleet_unavailable")), "{bad}");
    }
}

#[test]
fn a_busy_host_still_runs_its_own_cleanup_and_preview() {
    // #18543: one host's Clean up and Preview are never refused for a host in use; they run with
    // --allow-busy and the engine's per-entry guards decide. Only a cleanup already running stops them.
    let (_tmp, ws, conn) = scratch(true);
    let local = local_host(&ws);
    let calls = std::cell::RefCell::new(Calls::new());
    let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
        calls.borrow_mut().push((name.to_string(), cmd, max));
        Ok(add_job(&conn, name, "succeeded"))
    };
    for host in ["kakapo", local.as_str(), "ostrich"] {
        let rid = format!("busy{}", slug(host).replace('-', "")).chars().take(20).collect::<String>() + "0001";
        let (s, v) = post_run(&ws, &conn, host, &json!({ "kinds": ["scraps"], "request_id": rid }), None, &mut launch);
        assert_eq!((s, v["already_received"].as_bool()), (200, Some(false)), "{host}: {v}");
        assert!(read_meta(&ws, host, &rid).unwrap().unwrap().allow_busy, "{host}");
        let (s, v) = post_plan(&ws, host, &json!({ "kinds": ["scraps"] }), &mut launch, false);
        assert_eq!(s, 200, "preview {host}: {v}");
    }
    for (name, cmd, _) in calls.borrow().iter() {
        assert_eq!(cmd.last().map(String::as_str), Some("--allow-busy"), "{name}: {cmd:?}");
    }
    assert_eq!(calls.borrow().len(), 6);
    // A preview of this host's own kinds alone is the native preview: no host lease, no flag.
    let (s, _) = post_plan(&ws, &local, &json!({ "kinds": ["tmp"] }), &mut launch, false);
    assert_eq!((s, calls.borrow().last().unwrap().1.contains(&"--allow-busy".to_string())), (200, false));
    // A cleanup already running on the host still refuses another.
    let mut refuse = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("launched") };
    let a = launched(&ws, &conn, &["maxq"], &["scraps"], "running00001", false);
    let (s, v) = post_run(&ws, &conn, "maxq", &json!({ "kinds": ["scraps"], "request_id": "busyagain001" }), None, &mut refuse);
    assert_eq!((s, v["code"].as_str(), v["job_id"].as_i64()), (409, Some("busy"), Some(a.job_id)));
}

#[test]
fn hosts_in_use_are_named_for_every_reason() {
    let (_tmp, ws, _conn) = scratch(true);
    let local = local_host(&ws);
    for reason in ["exclusive_held", "serving_lock_held", "exclusive_queued", "serving_lock_queued", "unmapped_exclusive"] {
        for host in ["kakapo", local.as_str()] {
            let u = use_of(&with_used(&ws, host, reason), host);
            assert_eq!((u.in_use, u.reason.as_deref()), (true, Some(reason)), "{host} {reason}");
        }
    }
    // A host the source does not name counts as in use.
    assert!(use_of(&InUseMap::new(), "kakapo").in_use);
    // `unmapped_exclusive` makes every host in use, with that reason.
    let rep = crate::exclusive_hosts::ExclusiveHostsReport {
        schema: 1, reaped: 0, generated_at: now_iso(), unmapped_exclusive: true, unmapped_tickets: Vec::new(),
        hosts: [("kakapo".to_string(), crate::exclusive_hosts::ExclusiveHostEntry { host: "kakapo".into(), is_local: false, in_use: false, reason: None, holder: None,
            ticket_seq: None, blocking_resources: Vec::new(), shared_lock: None, capacity: 0, pressure_check: false, conflict_group: None })].into_iter().collect(),
    };
    let m = in_use_map(&ws, &rep);
    assert_eq!((m["kakapo"].in_use, m["kakapo"].reason.as_deref()), (true, Some("unmapped_exclusive")));
}

#[test]
fn cleanup_all_is_one_job_per_host_and_one_serialized_sparks_job() {
    let (_tmp, ws, conn) = scratch(true);
    let local = local_host(&ws);
    // maxq is already cleaning; kakapo is in use.
    let maxq_job = add_job(&conn, "host-gc-apply-maxq-earlier0001", "running");
    let mut m = meta_for("maxq", "earlier0001", "host-gc-apply-maxq-earlier0001", &["scraps".into()], 3, None, None, None, 3600, false);
    m.state = "launched".into();
    m.job_id = Some(maxq_job);
    write_json(&meta_path(&ws, "maxq", "earlier0001"), &m).unwrap();
    let map = with_used(&ws, "kakapo", "exclusive_held");
    let mut calls = Calls::new();
    // Skipping busy hosts: exactly the behaviour from before #18543.
    let body = json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "batch00000001", "skip_busy": true });
    let (s, v) = {
        let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
            let b = read_json(&batch_path(&ws, "batch00000001")).unwrap();
            assert_eq!(b["status"], "launching", "the batch file is written before the launch loop");
            calls.push((name.to_string(), cmd, max));
            Ok(add_job(&conn, name, "running"))
        };
        post_batch(&ws, &conn, &body, Some("ui-0123456789abcdef"), &mut launch, &mut |_: &[i64]| Ok(map.clone()))
    };
    assert_eq!(s, 200, "{v}");
    let names: Vec<&str> = calls.iter().map(|c| c.0.as_str()).collect();
    assert_eq!(names, [format!("host-gc-apply-{}-batch00000001", slug(&local)).as_str(), "host-gc-apply-group-sparks-batch00000001"]);
    let group = &calls[1];
    assert_eq!(group.1[3..], ["gc", "--apply", "--host", "ostrich,dodo,emu", "--kinds", "scraps", "--older-than-hours", "3", "--request", "batch00000001",
                              "--actor", "operator-ui", "--session", "ui-0123456789abcdef"].map(String::from));
    assert_eq!(group.2, 3 * (ENGINE_STEP_SECS + RUN_SLACK_SECS) + RUN_SLACK_SECS, "the group's --max-run is its hosts' budgets plus 300 s");
    assert!(calls.iter().all(|c| !c.1.iter().any(|a| a == "--allow-busy")), "skipping busy hosts: no job runs while busy");
    for h in SPARKS {
        let text = std::fs::read_to_string(meta_path(&ws, h, "batch00000001")).unwrap();
        assert!(!text.contains("allow_busy"), "the same record as before #18543: {text}");
    }
    assert_eq!((v["skip_busy"].as_bool(), read_json(&batch_path(&ws, "batch00000001")).unwrap()["skip_busy"].as_bool()), (Some(true), Some(true)));
    assert_eq!(calls[0].2, ENGINE_STEP_SECS + NATIVE_STEP_SECS + RUN_SLACK_SECS, "this host: the engine's scraps, then its own scraps kinds");
    assert!(calls[0].1.contains(&"scraps,builds,worktrees,task-caches,tmp".to_string()), "{:?}", calls[0].1);
    let row = |h: &str| v["hosts"].as_array().unwrap().iter().find(|r| r["host"] == h).cloned().unwrap();
    assert_eq!((row("maxq")["state"].as_str(), row("maxq")["job_id"].as_i64()), (Some("busy"), Some(maxq_job)));
    assert_eq!((row("kakapo")["state"].as_str(), row("kakapo")["reason"].as_str(), row("kakapo")["detail"].as_str()), (Some("skipped"), Some("exclusive_held"), Some("claude job #10290")));
    for h in SPARKS {
        assert_eq!((row(h)["state"].as_str(), row(h)["group"].as_str(), row(h)["job_id"].as_i64()), (Some("queued"), Some("sparks"), row("ostrich")["job_id"].as_i64()));
        let m = read_meta(&ws, h, "batch00000001").unwrap().unwrap();
        assert_eq!((m.state.as_str(), m.group.as_deref(), m.batch_id.as_deref()), ("launched", Some("sparks"), Some("batch00000001")));
    }
    // The same press again is the same batch; other contents under that id are refused; a second batch waits.
    let n = calls.len();
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("a second launch") };
    let (s, again) = post_batch(&ws, &conn, &body, None, &mut launch, &mut |_: &[i64]| Ok(map.clone()));
    assert_eq!((s, again["already_received"].as_bool(), again["batch_id"].as_str()), (200, Some(true), Some("batch00000001")));
    let changed = json!({ "scopes": ["scraps", "build_caches"], "older_than_hours": 3, "request_id": "batch00000001", "confirm": "build_caches" });
    assert_eq!(post_batch(&ws, &conn, &changed, None, &mut launch, &mut |_: &[i64]| Ok(map.clone())).1["code"], "request_id_conflict");
    let next = json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "batch00000002", "skip_busy": true });
    assert_eq!(post_batch(&ws, &conn, &next, None, &mut launch, &mut |_: &[i64]| Ok(map.clone())).1["code"], "busy");
    assert_eq!(calls.len(), n);
    // Waiting members are queued; the newest batch, the snapshot and a single press all find them through their meta.
    let (_, g) = get_batch(&ws, &conn);
    assert_eq!((g["state"].as_str(), g["totals"]["queued"].as_u64(), g["totals"]["skipped"].as_u64()), (Some("running"), Some(4), Some(2)), "{g}");
    let snap = snapshot_section(&ws, &conn, Ok(map.clone()));
    assert_eq!((snap["dodo"]["state"].as_str(), snap["dodo"]["job_id"].as_i64(), snap["dodo"]["batch_id"].as_str()), (Some("queued"), row("dodo")["job_id"].as_i64(), Some("batch00000001")));
    assert_eq!((snap["kakapo"]["state"].as_str(), snap["kakapo"]["in_use"].as_bool(), snap["kakapo"]["in_use_reason"].as_str()), (Some("idle"), Some(true), Some("exclusive_held")));
    assert_eq!(get_apply(&ws, &conn, "emu").1["group"], "sparks");
    let (s, b) = post_run(&ws, &conn, "dodo", &json!({ "kinds": ["scraps"], "request_id": "single000001" }), None, &mut launch);
    assert_eq!((s, b["code"].as_str(), b["job_id"].as_i64()), (409, Some("busy"), row("dodo")["job_id"].as_i64()));
    // The group reaches dodo: it runs, the rest still wait.
    write_json(&progress_path(&ws, "dodo", "batch00000001"), &json!({ "host": "dodo", "request_id": "batch00000001", "job_id": row("dodo")["job_id"], "step_started": now_iso(), "steps": [{ "key": "engine_scraps", "scope": "scraps", "status": "running" }] })).unwrap();
    assert_eq!(snapshot_section(&ws, &conn, Ok(map.clone()))["dodo"]["state"], "running");
    assert_eq!(get_apply(&ws, &conn, "dodo").1["steps"][0]["status"], "running");
    // The group job is stopped: dodo was the active host (unknown), emu never started (not run).
    conn.execute("UPDATE jobs SET status = 'stopped' WHERE name = 'host-gc-apply-group-sparks-batch00000001'", []).unwrap();
    assert_eq!(get_apply(&ws, &conn, "dodo").1["state"], "unknown");
    assert_eq!(get_apply(&ws, &conn, "emu").1["state"], "not_run");
    let (_, g) = get_batch(&ws, &conn);
    let dodo = g["hosts"].as_array().unwrap().iter().find(|r| r["host"] == "dodo").unwrap().clone();
    assert_eq!(dodo["step"], json!({ "key": "engine_scraps", "status": "running" }), "the step it was on: {dodo}");
    assert!(serde_json::to_vec(&g).unwrap().len() <= 8 * 1024);
    let gr = |h: &str| g["hosts"].as_array().unwrap().iter().find(|r| r["host"] == h).unwrap()["state"].clone();
    assert_eq!((gr("dodo"), gr("emu"), gr("ostrich")), (json!("unknown"), json!("not_run"), json!("not_run")));
}

#[test]
fn cleanup_all_checks_its_body_and_build_caches_need_the_confirm() {
    let (_tmp, ws, conn) = scratch(true);
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("launched") };
    for (body, code) in [
        (json!({ "scopes": ["scraps"], "older_than_hours": 12, "request_id": "batch00000001" }), "bad_request"),
        (json!({ "scopes": ["scraps"], "request_id": "batch00000001" }), "bad_request"),
        (json!({ "scopes": [], "older_than_hours": 3, "request_id": "batch00000001" }), "bad_request"),
        (json!({ "scopes": ["everything"], "older_than_hours": 3, "request_id": "batch00000001" }), "bad_request"),
        (json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "x" }), "bad_request"),
        (json!({ "scopes": ["build_caches"], "older_than_hours": 3, "request_id": "batch00000001" }), "confirm_required"),
        (json!({ "scopes": ["scraps", "build_caches"], "older_than_hours": 3, "request_id": "batch00000001", "confirm": true }), "confirm_required"),
    ] {
        let (s, v) = post_batch(&ws, &conn, &body, None, &mut launch, &mut |_: &[i64]| Ok(free_map(&ws)));
        assert_eq!((s, v["code"].as_str()), (400, Some(code)), "{body}");
    }
    for body in [json!({ "kinds": ["build_caches"], "request_id": "abcdefgh0001" }), json!({ "kinds": ["scraps", "build_caches"], "request_id": "abcdefgh0001", "confirm": "yes" })] {
        assert_eq!(post_run(&ws, &conn, "maxq", &body, None, &mut launch).1["code"], "confirm_required");
    }
    assert!(!batch_path(&ws, "batch00000001").exists() && !meta_path(&ws, "maxq", "abcdefgh0001").exists(), "a refusal writes nothing");
    // With the confirm the build caches run, in order after scraps; a preview of them never needs it.
    let mut calls = Calls::new();
    let mut rec = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
        calls.push((name.to_string(), cmd, max));
        Ok(add_job(&conn, name, "running"))
    };
    let (s, _) = post_run(&ws, &conn, "maxq", &json!({ "kinds": ["build_caches", "scraps"], "request_id": "abcdefgh0001", "confirm": "build_caches" }), None, &mut rec);
    assert_eq!(s, 200);
    let (s, _) = post_plan(&ws, "kakapo", &json!({ "kinds": ["build_caches"], "older_than_hours": 3 }), &mut rec, false);
    assert_eq!(s, 200);
    // An age outside 3 hours..10 years is refused on a host; every age in it is accepted.
    for (h, ok) in [(2, false), (3, true), (gc::MAX_AGE_HOURS, true), (gc::MAX_AGE_HOURS + 1, false)] {
        let (s, _) = post_plan(&ws, "kakapo", &json!({ "kinds": ["scraps"], "older_than_hours": h }), &mut rec, false);
        assert_eq!(s == 200, ok, "{h}");
    }
    assert!(calls[0].1.contains(&"scraps,build_caches".to_string()) && calls[0].2 == 2 * ENGINE_STEP_SECS + RUN_SLACK_SECS, "{:?}", calls[0]);
}

#[test]
fn no_scheduled_or_automatic_path_names_build_caches() {
    // Invariant 6: only the operator's own press (host_gc, through the dashboard) may name build caches or send the confirm.
    for (file, text) in [
        ("schedule.rs", include_str!("schedule.rs")), ("usage.rs", include_str!("usage.rs")), ("server_watch.rs", include_str!("server_watch.rs")),
        ("jobs.rs", include_str!("jobs.rs")), ("resource.rs", include_str!("resource.rs")), ("tmux.rs", include_str!("tmux.rs")),
        ("ocr.rs", include_str!("ocr.rs")), ("summarizer.rs", include_str!("summarizer.rs")), ("situations.rs", include_str!("situations.rs")),
        ("gc.rs", include_str!("gc.rs")), ("server.rs", include_str!("server.rs")), ("lib.rs", include_str!("lib.rs")), ("host_detail.rs", include_str!("host_detail.rs")),
    ] {
        let shipped = text.split("#[cfg(test)]").next().unwrap_or("");
        let code: String = shipped.lines().filter(|l| !l.trim_start().starts_with("//")).collect::<Vec<_>>().join("\n");
        for word in ["\"build_caches\"", "\"build-caches\"", "\"confirm\""] {
            assert!(!code.contains(word), "{file} names {word}");
        }
    }
}

#[test]
fn the_job_runs_each_host_in_turn_and_stops_a_host_at_its_first_bad_step() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let who = actor(&ws);
    set_status(&ws, "dodo", "scraps", "plan", "unreachable", None);
    let map = with_used(&ws, "emu", "serving_lock_held");
    let args = launched(&ws, &conn, &SPARKS, &["scraps", "build_caches"], "group0000001", true);
    let _ = &who;
    assert_eq!(run_apply(&ws, &mut conn, &args, &eng, &mut |_: &[i64]| Ok(map.clone())).unwrap(), 1, "dodo unreachable -> non-zero exit after summarizing all hosts");
    let res = |h: &str| read_json(&summary_path(&ws, h, "group0000001")).unwrap()["result"].clone();
    let o = res("ostrich");
    assert_eq!((o["status"].as_str(), o["steps"][0]["status"].as_str(), o["steps"][1]["status"].as_str()), (Some("ok"), Some("ok"), Some("ok")), "{o}");
    assert_eq!((o["removed_containers"].as_u64(), o["removed_paths"].as_u64(), o["freed_bytes"].as_u64(), o["removed_total"].as_u64()), (Some(2), Some(2), Some(2000), Some(4)));
    assert!(o["removed"].as_array().unwrap().iter().any(|r| r["path"] == "builds/wip-ostrich" && r["kind"] == "build_caches"), "{o}");
    assert!(o["removed"].as_array().unwrap().iter().any(|r| r["path"] == "container wip-c1"), "{o}");
    assert_eq!(o["kept_by_reason"], json!([{ "reason": "active_peerswarm_job", "count": 2 }, { "reason": "other", "count": 2 }]), "an odd reason key is other");
    let d = res("dodo");
    assert_eq!((d["status"].as_str(), d["steps"][0]["status"].as_str(), d["steps"][1]["status"].as_str()), (Some("unreachable"), Some("unreachable"), Some("not_run")));
    assert_eq!(res("emu")["status"], "skipped");
    assert_eq!((res("emu")["skip_reason"].as_str(), res("emu")["skip_holder"].as_str()), (Some("serving_lock_held"), Some("claude job #10290")));
    assert_eq!(o["stores"], json!([{ "store": "builds/wip-ostrich", "outcome": "cleared", "bytes": 1000 }]), "per-store outcomes of the build-cache step");
    let log = engine_log(&ws);
    assert!(!log.contains("--hosts dodo --class build-caches"), "after scraps did not finish, build caches never run: {log}");
    assert!(!log.contains("--hosts emu"), "a host in use at its turn is never contacted: {log}");
    for line in log.lines() {
        assert!(line.contains("--session ui-0123456789abcdef") && line.contains("--actor operator-ui") && line.contains("--json"), "{line}");
        assert!(!line.contains("--class all"), "one class per run");
        if line.contains("--apply") {
            assert!(line.contains("--plan-in ") && line.contains("--apply-timeout 1800") && line.contains("--remote-timeout 900"), "{line}");
        }
    }
    assert!(!log.contains("--no-kache"), "only this host's build caches leave kache to peerswarm gc");
    // Removals reach the host's audit list (one row each), without commands, argv or home paths.
    let (_, a) = get_audit(&ws, &conn, "ostrich", 20);
    assert_eq!(a["rows"].as_array().unwrap().len(), 4);
    let text = serde_json::to_string(&o).unwrap() + &serde_json::to_string(&a).unwrap();
    for bad in ["command", "argv", "cwd", "peerswarm_db", "/home/", "secret"] {
        assert!(!text.contains(bad), "{bad} in {text}");
    }
    assert_eq!(held_tickets(&conn), 0, "every host's reservation is released");
    // The report taught the server this host's classes and stores.
    let k = host_kinds(&ws, "ostrich");
    assert_eq!(
        (k.probed, k.kinds.iter().find(|v| v["key"] == "build_caches").unwrap()["stores"].clone()),
        (true, json!(["kache/aarch64", "sccache", "jit"]))
    );
}

#[test]
fn every_engine_status_maps_to_its_host_result() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    for (i, (mode, st, reason, want, want_reason, want_step2, want_exit)) in [
        ("plan", "lock_busy", Some("cache_gc_lock_held"), "lock_busy", Some("cache_gc_lock_held"), "not_run", 0),
        ("plan", "lock_busy", Some("peerswarm_gc_lock_held"), "lock_busy", Some("gc_lock_held"), "not_run", 0),
        ("plan", "skipped", Some("exclusive_lease_held"), "skipped", Some("exclusive_held"), "not_run", 0),
        // Clean plan errors proceed to independent build_caches (which removes 1000 bytes -> partial_error, exit 1).
        ("plan", "error", None, "partial_error", None, "ok", 1),
        ("plan", "noreport", None, "partial_error", None, "ok", 1),
        ("apply", "apply_timeout_deletions_unknown", None, "unknown", None, "not_run", 1),
        ("apply", "noreport", None, "unknown", None, "not_run", 1),
        ("apply", "partial_error", None, "partial_error", None, "ok", 1),
    ]
    .into_iter()
    .enumerate()
    {
        for f in std::fs::read_dir(ws.repo_root.join("scripts")).unwrap().flatten() {
            if f.file_name().to_string_lossy().starts_with("s") && f.file_name() != "scripts" {
                let _ = std::fs::remove_file(f.path());
            }
        }
        set_status(&ws, "kakapo", "scraps", mode, st, reason);
        let rid = format!("status00000{i}");
        let args = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], &rid, false);
        let job = args.job_id;
        let code = run_apply(&ws, &mut conn, &args, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
        assert_eq!(code, want_exit, "{st}");
        let job_st = if code == 0 { "succeeded" } else { "failed" };
        conn.execute("UPDATE jobs SET status = ?1 WHERE id = ?2", params![job_st, job]).unwrap();
        let r = read_json(&summary_path(&ws, "kakapo", &rid)).unwrap()["result"].clone();
        assert_eq!((r["status"].as_str(), r["skip_reason"].as_str()), (Some(want), want_reason), "{st}: {r}");
        assert_eq!(r["steps"][1]["status"], want_step2, "{st}: {r}");
        let state = get_apply(&ws, &conn, "kakapo").1["state"].clone();
        let expect = match want { "lock_busy" => "busy", "skipped" => "skipped", "error" => "failed", "unknown" => "unknown", _ => "ready" };
        assert_eq!(state, expect, "{st}");
        if want == "unknown" {
            assert_eq!(get_audit(&ws, &conn, "kakapo", 20).1["incomplete_after_job"].as_i64(), Some(job));
        }
    }
}

#[test]
fn this_hosts_own_steps_take_both_locks_and_stop_cleanly_at_their_deadline() {
    use std::fs::File;
    let (_tmp, ws, mut conn) = scratch(true);
    let local = local_host(&ws);
    let eng = engine(&ws);
    let old = std::time::SystemTime::now() - Duration::from_secs(10 * 3600);
    let scratch_dir = ws.work_dir.join("scratch").join("old-run");
    std::fs::create_dir_all(&scratch_dir).unwrap();
    std::fs::write(scratch_dir.join("f"), b"x").unwrap();
    File::options().write(true).open(scratch_dir.join("f")).unwrap().set_modified(old).unwrap();
    File::open(&scratch_dir).unwrap().set_modified(old).unwrap();
    // Another cleanup holds caches/cache-gc.lock: the step is lock_busy and removes nothing.
    std::fs::create_dir_all(&ws.caches_dir).unwrap();
    let held = File::options().create(true).append(true).open(ws.caches_dir.join("cache-gc.lock")).unwrap();
    held.try_lock().unwrap();
    let args = |conn: &Connection, rid: &str| launched(&ws, conn, &[local.as_str()], &["tmp", "kache"], rid, false);
    let a = args(&conn, "native000001");
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, &local, "native000001")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["skip_reason"].as_str(), r["steps"][1]["status"].as_str()), (Some("lock_busy"), Some("cache_gc_lock_held"), Some("not_run")), "{r}");
    assert!(scratch_dir.exists());
    drop(held);
    // Free: the old scratch folder goes, kache (no store here) after it.
    let a = args(&conn, "native000002");
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(held_tickets(&conn), 0, "its reservation is released");
    let r = read_json(&summary_path(&ws, &local, "native000002")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["steps"][0]["key"].as_str(), r["steps"][1]["key"].as_str()), (Some("ok"), Some("native_scraps"), Some("native_kache")), "{r}");
    assert!(!scratch_dir.exists(), "{r}");
    assert_eq!(r["removed"][0]["path"], "work/scratch/old-run", "relative to the state folder: {r}");
    // The wrapper holds neither lock once its steps are done.
    for l in [ws.caches_dir.join("cache-gc.lock"), ws.work_dir.join("gc.lock")] {
        let f = File::options().create(true).append(true).open(&l).unwrap();
        f.try_lock().unwrap();
    }
    assert!(eng.program.is_some() && !engine_log(&ws).contains("--hosts"), "no engine step was asked for");
    // The deadline between two removals is partial_error; a kache subprocess timeout is unknown.
    let rep = gc::ApplyReport { deadline_reached: true, ..Default::default() };
    assert_eq!(native_out(&ws, Ok(rep)).status, "partial_error");
    let rep = gc::ApplyReport { failed: vec![json!({ "kind": "kache", "path": "/x", "status": "unknown", "error": "timeout" })], ..Default::default() };
    assert_eq!(native_out(&ws, Ok(rep)).status, "unknown");
    assert_eq!(native_reason_key("modified 30 min ago (within 3 h)"), "within_grace_window");
    assert_eq!(native_reason_key("referenced by active job #7"), "active_peerswarm_job");
    assert_eq!(native_reason_key("systemd user-unit check failed (fail closed): x"), "fail_closed");
    assert_eq!(native_reason_key("something new"), "other");
}

fn meta_case(ws: &Workspace, conn: &Connection, rid: &str, job: Option<&str>, group: bool, progress_started: bool, summary: Option<Value>) -> View {
    let mut m = meta_for("maxq", rid, "j", &["scraps".into()], 3, None, group.then_some("sparks"), None, 3600, false);
    if let Some(st) = job {
        m.job_id = Some(add_job(conn, &format!("host-gc-apply-maxq-{rid}"), st));
        m.state = "launched".into();
    }
    write_json(&meta_path(ws, "maxq", rid), &m).unwrap();
    let ids = json!({ "host": "maxq", "request_id": rid, "job_id": m.job_id });
    if progress_started {
        let mut p = ids.clone();
        p["step_started"] = now_iso().into();
        p["steps"] = json!([]);
        write_json(&progress_path(ws, "maxq", rid), &p).unwrap();
    }
    if let Some(r) = summary {
        let mut v = ids.clone();
        v["result"] = r;
        v["finished_at"] = now_iso().into();
        write_json(&summary_path(ws, "maxq", rid), &v).unwrap();
    }
    let job = m.job_id.and_then(|id| job_by_id(conn, id).unwrap());
    view(ws, &Run { rid: rid.into(), meta: Some(m), job }, "maxq")
}

#[test]
fn every_state_of_one_cleanup() {
    let (_tmp, ws, conn) = scratch(true);
    assert_eq!(get_apply(&ws, &conn, "maxq").1["state"], "never");
    let r = |status: &str, removed: u64| json!({ "status": status, "removed_total": removed, "freed_bytes": removed, "steps": [] });
    for (rid, job, group, started, summary, want) in [
        ("case000001", None, false, false, None, "launching"),
        ("case000002", Some("running"), false, false, None, "queued"),
        ("case000003", Some("running"), false, true, None, "running"),
        ("case000004", Some("running"), true, false, None, "queued"),
        ("case000005", Some("succeeded"), false, true, Some(r("ok", 3)), "ready"),
        ("case000006", Some("succeeded"), false, true, Some(r("partial_error", 3)), "ready"),
        ("case000007", Some("succeeded"), false, true, Some(r("unreachable", 0)), "ready"),
        ("case000008", Some("succeeded"), false, false, Some(r("skipped", 0)), "skipped"),
        ("case000009", Some("succeeded"), false, true, Some(r("lock_busy", 0)), "busy"),
        ("case000010", Some("succeeded"), false, true, Some(r("error", 0)), "failed"),
        ("case000011", Some("succeeded"), false, true, Some(r("unknown", 0)), "unknown"),
        ("case000012", Some("failed"), false, true, None, "unknown"),
        ("case000013", Some("stopped"), true, false, None, "not_run"),
        ("case000014", Some("failed"), false, false, None, "failed"),
        ("case000015", Some("succeeded"), false, true, Some(json!({ "status": "error" })), "failed"),
        ("case000016", Some("succeeded"), false, true, Some(json!({ "nonsense": true })), "unknown"),
        ("case000018", Some("succeeded"), false, true, Some(r("error", 3)), "ready"),
    ] {
        assert_eq!(meta_case(&ws, &conn, rid, job, group, started, summary).state, want, "{rid}");
    }
    // An error after removals is partly done: the card's partial_error, never an unknown card.
    assert_eq!(get_apply(&ws, &conn, "maxq").1["result"]["status"], "partial_error", "case000018 is the newest");
    // A meta left at launching with no job after a restart reads as failed (was not started).
    let mut m = meta_for("maxq", "case000017", "j", &["scraps".into()], 3, None, None, None, 3600, false);
    m.created_at = "2026-01-01T00:00:00Z".into();
    write_json(&meta_path(&ws, "maxq", "case000017"), &m).unwrap();
    assert_eq!(view(&ws, &Run { rid: "case000017".into(), meta: Some(m.clone()), job: None }, "maxq").state, "failed");
    m.state = "launch_failed".into();
    assert_eq!(view(&ws, &Run { rid: "case000017".into(), meta: Some(m), job: None }, "maxq").state, "failed");
}

#[test]
fn summaries_stay_bounded_and_carry_no_commands_or_home_paths() {
    let (_tmp, ws, mut conn) = scratch(true);
    let rows: Vec<Value> = (0..5000).map(|i| json!({ "kind": "build_dir", "cleanup_class": "scraps", "target": format!("/home/someone/Developer/x/peerswarm.state/caches/builds/wip-{i}-{}", "y".repeat(60)),
        "bytes": i, "command": "rm -rf /home/someone", "argv": ["a"], "cwd": "/home/someone", "workdir": "/home/someone" })).collect();
    let entry = json!({ "host": "kakapo", "status": "ok", "removed": rows, "kept": (0..300).map(|i| json!({ "reason_keys": [format!("r{i}")] })).collect::<Vec<_>>(),
        "errors": (0..200).map(|i| format!("failed /home/someone/{i}: {}", "z".repeat(300))).collect::<Vec<_>>(), "warnings": (0..100).map(|_| "w".repeat(400)).collect::<Vec<_>>(),
        "peerswarm_db": "/home/someone/peerswarm.db", "totals": {} });
    assert!(serde_json::to_vec(&json!({ "schema": 1, "hosts": [entry.clone()] })).unwrap().len() > 600_000, "a report the size of a real one");
    let out = engine_out(&entry, true);
    let res = compose(&steps(false, &["scraps".into()]), &[(Step { key: "engine_scraps", scope: "scraps" }, out)], true);
    let bytes = serde_json::to_vec(&res).unwrap();
    assert!(bytes.len() <= REPLY_MAX, "{}", bytes.len());
    let text = String::from_utf8(bytes).unwrap();
    for bad in ["\"command\"", "\"argv\"", "\"cwd\"", "\"workdir\"", "peerswarm_db", "/home/"] {
        assert!(!text.contains(bad), "{bad}");
    }
    assert_eq!((res["removed_total"].as_u64(), res["failed_total"].as_u64()), (Some(5000), Some(200)));
    assert!(res["removed"].as_array().unwrap().len() <= 50 && res["removed"][0]["bytes"] == 4999, "largest first");
    assert!(res["warnings"].as_array().unwrap().len() <= 20 && res["warnings"][0].as_str().unwrap().chars().count() <= 200);
    // The whole gc/apply reply stays under 32 KiB.
    let mut m = meta_for("kakapo", "big0000001", "j", &["scraps".into()], 3, None, None, None, 3600, false);
    m.job_id = Some(add_job(&conn, "host-gc-apply-kakapo-big0000001", "succeeded"));
    write_json(&meta_path(&ws, "kakapo", "big0000001"), &m).unwrap();
    write_json(&summary_path(&ws, "kakapo", "big0000001"), &json!({ "host": "kakapo", "request_id": "big0000001", "job_id": m.job_id, "result": res })).unwrap();
    let reply = get_apply(&ws, &conn, "kakapo").1;
    assert_eq!(reply["state"], "ready");
    assert!(serde_json::to_vec(&reply).unwrap().len() <= REPLY_MAX);
    // gc/audit drops argv and cwd, which peerswarm gc records.
    conn.execute(
        "INSERT INTO events (kind, actor, summary, details_json, created_at) VALUES ('gc.remove', 'operator-ui', 'x', ?1, ?2)",
        params![json!({ "host": "kakapo", "path": "/home/someone/x", "argv": ["peerswarm", "gc"], "cwd": "/home/someone", "bytes": 1, "time": now_iso() }).to_string(), now_iso()],
    )
    .unwrap();
    let a = serde_json::to_string(&get_audit(&ws, &conn, "kakapo", 5).1).unwrap();
    assert!(!a.contains("argv") && !a.contains("cwd") && !a.contains("/home/someone") && a.contains("~/x"), "{a}");
    let _ = &mut conn;
}

#[test]
fn the_snapshot_section_names_every_host_and_stays_small() {
    let (_tmp, ws, conn) = scratch(true);
    let mut map = with_used(&ws, "dodo", "serving_lock_held");
    map.get_mut("dodo").unwrap().holder = Some("h".repeat(300));
    let s = snapshot_section(&ws, &conn, Ok(map));
    assert_eq!(s.as_object().unwrap().len(), fleet_hosts(&ws).len(), "every configured host, with or without telemetry");
    for (h, v) in s.as_object().unwrap() {
        assert!(serde_json::to_vec(v).unwrap().len() <= 320, "{h}: {v}");
        assert_eq!((v["supported"].as_bool(), v["state"].as_str()), (Some(true), Some("idle")), "{h}");
    }
    assert_eq!(s["dodo"]["in_use_holder"].as_str().unwrap().chars().count(), 80);
    assert_eq!(s["maxq"]["scopes"], json!(["scraps", "docker", "build_caches"]));
    assert!(s["maxq"].get("stores").is_none(), "not looked at yet: no store names");
    write_json(&classes_path(&ws, "kakapo"), &json!({ "applicable_classes": ["scraps", "build-caches"], "present_build_caches": ["kache/aarch64", "sccache"] })).unwrap();
    assert_eq!(snapshot_section(&ws, &conn, Ok(free_map(&ws)))["kakapo"]["stores"], json!(["kache/aarch64", "sccache"]));
    // The in-use source could not be read: every host is in use, never free.
    let s = snapshot_section(&ws, &conn, Err("db locked".into()));
    assert!(s.as_object().unwrap().values().all(|v| v["in_use"] == true));
}

#[test]
fn another_host_is_measured_over_one_ssh_call_and_never_while_in_use() {
    use std::os::unix::fs::PermissionsExt;
    let (tmp, ws, conn) = scratch(true);
    let ssh = tmp.path().join("ssh");
    let log = tmp.path().join("ssh.log");
    std::fs::write(&ssh, format!("#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\ncat <<'X'\n@@df\n 983000000000 212000000000\n@@du\n800\tbuilds/wip-a/\n200\tbuilds/wip-b/\n5000\tkache/\n70\tmodels/\n@@mt\n1765400000\tbuilds/\n1765400000\tkache/\n@@docker\nwip-codex\tcuteafd-dev:cpu\tUp 3 hours\n@@end\nX\n", log.display())).unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let out = ws.work_dir.join("data").join("host-storage").join("kakapo.json");
    scan_remote(&ws, "kakapo", &out, &mut |_: &[i64]| Ok(free_map(&ws)), &ssh.display().to_string(), false).unwrap();
    let call = std::fs::read_to_string(&log).unwrap();
    assert!(call.starts_with("-T -o BatchMode=yes -o ConnectTimeout=8 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -- kakapo R=\"$HOME\"/'Developer/host585/peerswarm.state/caches';"), "{call}");
    assert_eq!(held_tickets(&conn), 0, "the scan's reservation is released");
    let v = read_json(&out).unwrap();
    let cat = |k: &str| v["categories"].as_array().unwrap().iter().find(|c| c["key"] == k).cloned().unwrap();
    assert_eq!((cat("kache")["gc_kind"].as_str(), cat("builds")["gc_kind"].as_str(), cat("models")["gc_kind"].clone()), (Some("build_caches"), Some("scraps"), Value::Null));
    assert_eq!((cat("builds")["bytes"].as_u64(), cat("builds")["entries"].as_u64(), cat("builds")["largest"][0]["name"].as_str()), (Some(1000), Some(2), Some("wip-a")));
    assert_eq!((v["disk"]["total_bytes"].as_u64(), v["disk"]["free_bytes"].as_u64(), v["containers"][0]["name"].as_str()), (Some(983000000000), Some(212000000000), Some("wip-codex")));
    assert!(!v.to_string().contains("/home/"));
    // In use: no SSH, the cached numbers stay, and the page is told it was skipped.
    scan_remote(&ws, "kakapo", &out, &mut |_: &[i64]| Ok(with_used(&ws, "kakapo", "exclusive_held")), &ssh.display().to_string(), false).unwrap();
    assert_eq!(std::fs::read_to_string(&log).unwrap().lines().count(), 1, "no second ssh");
    let cached = read_json(&out).unwrap();
    assert_eq!((cached["disk"].clone(), cached["categories"].clone()), (v["disk"].clone(), v["categories"].clone()));
    let page = storage_view(&ws, &conn, "kakapo", Some(cached), "ready", Some(7));
    assert_eq!((page["state"].as_str(), page["skip_reason"].as_str(), page["stale"].as_bool()), (Some("skipped"), Some("exclusive_held"), Some(false)));
    // A cleanup that removed something after the measurement makes it stale.
    let mut m = meta_for("kakapo", "after00001", "j", &["scraps".into()], 3, None, None, None, 3600, false);
    m.job_id = Some(add_job(&conn, "host-gc-apply-kakapo-after00001", "succeeded"));
    write_json(&meta_path(&ws, "kakapo", "after00001"), &m).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    write_json(&summary_path(&ws, "kakapo", "after00001"), &json!({ "host": "kakapo", "request_id": "after00001", "job_id": m.job_id, "finished_at": now_iso(), "result": { "status": "ok", "removed_total": 2, "freed_bytes": 9 } })).unwrap();
    let page = storage_view(&ws, &conn, "kakapo", read_json(&out), "ready", Some(7));
    assert_eq!(page["stale_reason"], "cleanup_since");
    // Not a configured remote host: refused before anything runs.
    assert!(scan_remote(&ws, "nowhere", &out, &mut |_: &[i64]| Ok(free_map(&ws)), "/bin/false", false).is_err());
}

fn no_trace(ws: &Workspace, conn: &Connection) {
    assert!(engine_log(ws).is_empty(), "the engine was run: {}", engine_log(ws));
    assert_eq!(held_tickets(conn), 0, "a lease is left");
    let removals: i64 = conn.query_row("SELECT COUNT(*) FROM events WHERE kind = 'gc.remove'", [], |r| r.get(0)).unwrap();
    assert_eq!(removals, 0);
}

#[test]
fn the_command_line_refuses_what_it_does_not_bind_before_anything_runs() {
    let (_tmp, ws, conn) = scratch(true);
    let apply = CliArgs {
        apply: true, host: Some("kakapo".into()), kinds: vec!["scraps".into()], older_than_hours: Some(3), actor: Some("operator-ui".into()),
        session: Some(SESSION.into()), request: Some("abcdefgh0001".into()), job_id: Some("7".into()), ..Default::default()
    };
    let CliRun::Apply(a) = cli_args(&ws, apply.clone()).unwrap() else { panic!("an apply") };
    assert_eq!((a.hosts, a.kinds, a.older_than_hours, a.job_id, a.actor.session.as_deref()), (vec!["kakapo".to_string()], vec!["scraps".to_string()], 3, 7, Some(SESSION)));
    let preview = CliArgs { apply: false, request: None, job_id: None, out: Some(ws.work_dir.join("p.json")), ..apply.clone() };
    assert!(matches!(cli_args(&ws, preview.clone()), Ok(CliRun::Preview { .. })));
    let bad: Vec<(&str, CliArgs)> = vec![
        ("a saved plan", CliArgs { from_plan: Some("/tmp/p.json".into()), ..apply.clone() }),
        ("a plan to save", CliArgs { plan_out: Some("/tmp/p.json".into()), ..apply.clone() }),
        ("days", CliArgs { older_than_days: Some(1), ..apply.clone() }),
        ("no age", CliArgs { older_than_hours: None, ..apply.clone() }),
        ("under 3 hours", CliArgs { older_than_hours: Some(2), ..apply.clone() }),
        ("no host", CliArgs { host: None, ..apply.clone() }),
        ("an unknown host", CliArgs { host: Some("nowhere".into()), ..apply.clone() }),
        ("an alias", CliArgs { host: Some("local".into()), ..apply.clone() }),
        ("a host twice", CliArgs { host: Some("kakapo,kakapo".into()), ..apply.clone() }),
        ("no kinds", CliArgs { kinds: vec![], ..apply.clone() }),
        ("an unknown kind", CliArgs { kinds: vec!["everything".into()], ..apply.clone() }),
        ("a kind twice", CliArgs { kinds: vec!["scraps,scraps".into()], ..apply.clone() }),
        ("no actor", CliArgs { actor: None, ..apply.clone() }),
        ("an unknown actor", CliArgs { actor: Some("mallory".into()), ..apply.clone() }),
        ("no request", CliArgs { request: None, ..apply.clone() }),
        ("a bad request", CliArgs { request: Some("a b".into()), ..apply.clone() }),
        ("not a job", CliArgs { job_id: None, ..apply.clone() }),
        ("a bad job id", CliArgs { job_id: Some("7; x".into()), ..apply.clone() }),
        ("--out with --apply", CliArgs { out: Some("/tmp/x.json".into()), ..apply.clone() }),
        ("--plan with --apply", CliArgs { plan: true, ..apply.clone() }),
        ("a preview of two hosts", CliArgs { host: Some("kakapo,maxq".into()), ..preview.clone() }),
        ("a preview with no file", CliArgs { out: None, ..preview.clone() }),
        ("a preview with a request", CliArgs { request: Some("abcdefgh0001".into()), ..preview.clone() }),
    ];
    for (why, args) in bad {
        let e = cli_args(&ws, args).err().unwrap_or_else(|| panic!("{why} was accepted"));
        assert!(format!("{e:#}").contains("nothing was run") || why == "an unknown actor", "{why}: {e:#}");
    }
    assert!(!dir(&ws).exists(), "nothing was written");
    no_trace(&ws, &conn);
}

#[test]
fn the_job_runs_only_as_the_cleanup_recorded_for_it() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let base = launched(&ws, &conn, &["kakapo"], &["scraps"], "bind00000001", false);
    let other_job = add_job(&conn, "host-gc-apply-kakapo-other0000001", "running");
    let copy = |f: &dyn Fn(&mut ApplyArgs)| {
        let mut a = ApplyArgs { hosts: base.hosts.clone(), kinds: base.kinds.clone(), older_than_hours: 3, request_id: base.request_id.clone(), actor: actor(&ws), job_id: base.job_id, unit: base.unit.clone(), allow_busy: false };
        f(&mut a);
        a
    };
    let cases: Vec<(&str, ApplyArgs)> = vec![
        ("another job", copy(&|a| a.job_id = other_job)),
        ("no such job", copy(&|a| a.job_id = 999_999)),
        ("another session", copy(&|a| a.actor = gc::Actor::new(&ws, "operator-ui", Some("ui-ffffffffffffffff".into())).unwrap())),
        ("another actor", copy(&|a| a.actor = gc::Actor::new(&ws, "operator", Some(SESSION.into())).unwrap())),
        ("another age", copy(&|a| a.older_than_hours = 4)),
        ("other kinds", copy(&|a| a.kinds = vec!["scraps".into(), "build_caches".into()])),
        ("a host twice", copy(&|a| a.hosts = vec!["kakapo".into(), "kakapo".into()])),
        ("a host with no record", copy(&|a| a.hosts = vec!["maxq".into()])),
        ("another request", copy(&|a| a.request_id = "bind00000002".into())),
    ];
    for (why, a) in cases {
        let e = run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).err().unwrap_or_else(|| panic!("{why} ran"));
        assert!(format!("{e:#}").contains("nothing was run"), "{why}: {e:#}");
        assert!(read_json(&summary_path(&ws, "kakapo", "bind00000001")).is_none() && read_json(&progress_path(&ws, "kakapo", "bind00000001")).is_none(), "{why} wrote a file");
        no_trace(&ws, &conn);
    }
    // A record that is not launched, or a file of another run: refused the same way.
    let mut m = read_meta(&ws, "kakapo", "bind00000001").unwrap().unwrap();
    m.state = "launch_failed".into();
    write_json(&meta_path(&ws, "kakapo", "bind00000001"), &m).unwrap();
    assert!(run_apply(&ws, &mut conn, &base, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).is_err());
    m.state = "launched".into();
    write_json(&meta_path(&ws, "kakapo", "bind00000001"), &m).unwrap();
    write_json(&progress_path(&ws, "kakapo", "bind00000001"), &json!({ "host": "kakapo", "request_id": "bind00000001", "job_id": other_job })).unwrap();
    assert!(run_apply(&ws, &mut conn, &base, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).is_err());
    std::fs::remove_file(progress_path(&ws, "kakapo", "bind00000001")).unwrap();
    no_trace(&ws, &conn);
    // The recorded job itself runs.
    run_apply(&ws, &mut conn, &base, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "bind00000001")).unwrap()["result"]["status"], "ok");
}

#[test]
fn engine_reports_count_only_for_the_run_that_asked() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let reset = |ws: &Workspace| {
        for f in std::fs::read_dir(ws.repo_root.join("scripts")).unwrap().flatten() {
            let n = f.file_name().to_string_lossy().into_owned();
            if n.starts_with("st-") || n.starts_with("sr-") || n.starts_with("bad-") || n == "calls.log" {
                std::fs::remove_file(f.path()).unwrap();
            }
        }
    };
    let audit = |conn: &Connection| -> i64 { conn.query_row("SELECT COUNT(*) FROM events WHERE kind = 'gc.remove'", [], |r| r.get(0)).unwrap() };
    // A preview that is not this run's: nothing is removed and the removal is never asked for.
    for (i, bad) in ["host", "mode", "stale", "session", "exit"].into_iter().enumerate() {
        reset(&ws);
        std::fs::write(ws.repo_root.join("scripts").join("bad-kakapo-scraps-plan"), bad).unwrap();
        let a = launched(&ws, &conn, &["kakapo"], &["scraps"], &format!("badplan000{i}"), false);
        run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
        let r = read_json(&summary_path(&ws, "kakapo", &a.request_id)).unwrap()["result"].clone();
        assert_eq!(r["status"], "error", "{bad}: {r}");
        assert!(!engine_log(&ws).contains("--apply"), "{bad}: removal asked for after a preview that is not this run's");
        assert_eq!(get_apply(&ws, &conn, "kakapo").1["state"], "failed", "{bad}: nothing was removed");
    }
    // A removal report that is not this run's: what was removed is unknown, nothing is mirrored.
    for (i, bad) in ["host", "stale", "plan", "exit"].into_iter().enumerate() {
        reset(&ws);
        std::fs::write(ws.repo_root.join("scripts").join("bad-kakapo-scraps-apply"), bad).unwrap();
        let before = audit(&conn);
        let a = launched(&ws, &conn, &["kakapo"], &["scraps"], &format!("badapply00{i}"), false);
        run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
        let r = read_json(&summary_path(&ws, "kakapo", &a.request_id)).unwrap()["result"].clone();
        assert_eq!(r["status"], "unknown", "{bad}: {r}");
        assert_eq!(audit(&conn), before, "{bad}: removals mirrored from a report that is not this run's");
    }
    // An earlier run's report at the same path is never read for a run that wrote none.
    reset(&ws);
    let a = launched(&ws, &conn, &["kakapo"], &["scraps"], "stale0000001", false);
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let kept = std::fs::read(raw_path(&ws, "kakapo", "stale0000001", "engine_scraps")).unwrap();
    set_status(&ws, "kakapo", "scraps", "apply", "noreport", None);
    let b = launched(&ws, &conn, &["kakapo"], &["scraps"], "stale0000002", false);
    std::fs::write(raw_path(&ws, "kakapo", "stale0000002", "engine_scraps"), &kept).unwrap();
    run_apply(&ws, &mut conn, &b, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "stale0000002")).unwrap()["result"]["status"], "unknown");
    // A preview job: the second one exits 2 with no report, and leaves no preview at all.
    reset(&ws);
    let out = plan_path(&ws, "kakapo");
    let kinds = vec!["scraps".to_string()];
    run_preview(&ws, &mut conn, "kakapo", &kinds, 3, &eng, &actor(&ws), &out, Some(1), false, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&out).unwrap()["reclaimable_paths"], 1);
    set_status(&ws, "kakapo", "scraps", "plan", "noreport", None);
    let e = run_preview(&ws, &mut conn, "kakapo", &kinds, 3, &eng, &actor(&ws), &out, Some(1), false, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap_err();
    assert!(format!("{e:#}").contains("wrote no report"), "{e:#}");
    assert!(!out.exists(), "the first preview's file is not served as the second's");
    // Exit 0 with a report that is not ok, or a report of another host: the preview fails too.
    reset(&ws);
    std::fs::write(ws.repo_root.join("scripts").join("bad-kakapo-scraps-plan"), "host").unwrap();
    assert!(run_preview(&ws, &mut conn, "kakapo", &kinds, 3, &eng, &actor(&ws), &out, Some(1), false, &mut |_: &[i64]| Ok(free_map(&ws))).is_err() && !out.exists());
    assert_eq!(held_tickets(&conn), 0);
}

#[test]
fn a_stop_after_removals_is_partial_error_and_messages_hide_home() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    set_status(&ws, "kakapo", "build-caches", "apply", "error", None);
    let a = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], "partial00001", false);
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![a.job_id]).unwrap();
    let v = get_apply(&ws, &conn, "kakapo").1;
    assert_eq!((v["state"].as_str(), v["result"]["status"].as_str(), v["result"]["steps"][1]["status"].as_str()), (Some("ready"), Some("partial_error"), Some("error")), "{v}");
    assert!(v["result"]["warnings"][0].as_str().unwrap().starts_with("Stopped at engine_build_caches (error)"), "{v}");
    for (text, want) in [
        ("failed (/home/tj/x/y)", "failed (~/x/y)"),
        ("kakapo:/home/tj/peerswarm.state", "kakapo:~/peerswarm.state"),
        ("command=/home/someone/run", "command=~/run"),
        ("'/home/u/a' and \"/home/u\"", "'~/a' and \"~\""),
        ("/home/ alone", "/home/ alone"),
    ] {
        assert_eq!(home_rel_text(text), want);
    }
    let o = engine_out(&json!({ "host": "kakapo", "status": "error", "detail": "", "error": "no root (/home/tj/caches)" }), true);
    assert_eq!(o.warnings, vec!["no root (~/caches)".to_string()], "an empty detail does not hide the error");
}

#[test]
fn recovery_reads_uncertain_state_as_busy_and_never_runs_again() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let mut launches = 0;
    let body = |rid: &str| json!({ "kinds": ["scraps"], "older_than_hours": 3, "request_id": rid });
    // 1. The server stopped after queueing the job, before writing its id: the job is found by its exact name.
    let m = meta_for("kakapo", "recov0000001", "host-gc-apply-kakapo-recov0000001", &["scraps".into()], 3, None, None, Some(SESSION), 3600, false);
    write_json(&meta_path(&ws, "kakapo", "recov0000001"), &m).unwrap();
    let j = add_job(&conn, &m.job_name, "running");
    let v = get_apply(&ws, &conn, "kakapo").1;
    assert_eq!((v["state"].as_str(), v["job_id"].as_i64()), (Some("queued"), Some(j)));
    {
        let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { launches += 1; Ok(1) };
        assert_eq!(post_run(&ws, &conn, "kakapo", &body("recov0000002"), None, &mut launch).1["code"], "busy");
    }
    assert!(reconcile(&ws, &conn) >= 1);
    let m = read_meta(&ws, "kakapo", "recov0000001").unwrap().unwrap();
    assert_eq!((m.state.as_str(), m.job_id, m.reconciled_at.is_some()), ("launched", Some(j), true));
    // 2. Its job's row is gone: it may still run, so the host is busy until its run limit has passed.
    conn.execute("DELETE FROM jobs WHERE id = ?1", params![j]).unwrap();
    assert_eq!(get_apply(&ws, &conn, "kakapo").1["state"], "unknown");
    {
        let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { launches += 1; Ok(1) };
        let (s, v) = post_run(&ws, &conn, "kakapo", &body("recov0000002"), None, &mut launch);
        assert_eq!((s, v["code"].as_str()), (409, Some("busy")));
        assert!(v["error"].as_str().unwrap().contains("may still be running"), "{v}");
    }
    assert_eq!(launches, 0);
    let mut m = read_meta(&ws, "kakapo", "recov0000001").unwrap().unwrap();
    m.created_at = "2020-01-01T00:00:00Z".into();
    write_json(&meta_path(&ws, "kakapo", "recov0000001"), &m).unwrap();
    {
        let mut launch = |name: &str, _: Vec<String>, _: u64| -> Result<i64> { launches += 1; Ok(add_job(&conn, name, "running")) };
        assert_eq!(post_run(&ws, &conn, "kakapo", &body("recov0000002"), None, &mut launch).0, 200);
    }
    assert_eq!(launches, 1, "past its run limit the old job has certainly ended");
    // 3. A meta left launching with no job under its name: launch_failed, and a retry of that press says so.
    let mut m = meta_for("maxq", "recov0000003", "host-gc-apply-maxq-recov0000003", &["scraps".into()], 3, None, None, Some(SESSION), 3600, false);
    m.created_at = "2020-01-01T00:00:00Z".into();
    write_json(&meta_path(&ws, "maxq", "recov0000003"), &m).unwrap();
    reconcile(&ws, &conn);
    assert_eq!(read_meta(&ws, "maxq", "recov0000003").unwrap().unwrap().state, "launch_failed");
    {
        let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("relaunched") };
        let (s, v) = post_run(&ws, &conn, "maxq", &body("recov0000003"), None, &mut launch);
        assert_eq!((s, v["code"].as_str()), (500, Some("launch_failed")), "{v}");
        // An id one host already used is not a batch's.
        let (s, v) = post_batch(&ws, &conn, &json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "recov0000003" }), None, &mut launch, &mut |_: &[i64]| Ok(free_map(&ws)));
        assert_eq!((s, v["code"].as_str()), (409, Some("request_id_conflict")));
    }
    // 4. A batch whose server stopped inside its launch loop: its rows say what was started.
    let gj = add_job(&conn, "host-gc-apply-group-sparks-recov0000004", "running");
    let mut om = meta_for("ostrich", "recov0000004", "host-gc-apply-group-sparks-recov0000004", &["scraps".into()], 3, Some("recov0000004"), Some("sparks"), Some(SESSION), 7000, false);
    om.created_at = "2020-01-01T00:00:00Z".into();
    write_json(&meta_path(&ws, "ostrich", "recov0000004"), &om).unwrap();
    let row = |h: &str, st: &str| json!({ "host": h, "group": if SPARKS.contains(&h) { Some("sparks") } else { None }, "state": st, "job_id": null });
    write_json(&batch_path(&ws, "recov0000004"), &json!({ "batch_id": "recov0000004", "scopes": ["scraps"], "older_than_hours": 3, "started_at": "2020-01-01T00:00:00Z",
        "status": "launching", "hosts": [row("ostrich", "queued"), row("dodo", "queued"), row("maxq", "skipped")] })).unwrap();
    let g = get_batch(&ws, &conn).1;
    let st = |g: &Value, h: &str| g["hosts"].as_array().unwrap().iter().find(|r| r["host"] == h).unwrap()["state"].clone();
    assert_eq!((g["state"].as_str(), st(&g, "ostrich"), st(&g, "dodo")), (Some("running"), json!("queued"), json!("launch_failed")), "{g}");
    {
        let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("a second batch") };
        assert_eq!(post_batch(&ws, &conn, &json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "recov0000005" }), None, &mut launch, &mut |_: &[i64]| Ok(free_map(&ws))).1["code"], "busy");
    }
    reconcile(&ws, &conn);
    let b = read_json(&batch_path(&ws, "recov0000004")).unwrap();
    assert_eq!((b["status"].as_str(), b["hosts"][1]["state"].as_str(), b["reconciled_at"].is_string()), (Some("launched"), Some("launch_failed"), true));
    assert_eq!(read_meta(&ws, "ostrich", "recov0000004").unwrap().unwrap().job_id, Some(gj), "found by its exact name");
    // 5. A job started again never runs a host twice.
    let a = launched(&ws, &conn, &["kakapo"], &["scraps"], "recov0000006", false);
    write_json(&progress_path(&ws, "kakapo", "recov0000006"), &json!({ "host": "kakapo", "request_id": "recov0000006", "job_id": a.job_id, "step_started": now_iso(), "steps": [] })).unwrap();
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "recov0000006")).unwrap();
    assert_eq!(r["result"]["status"], "unknown");
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "recov0000006")).unwrap(), r, "a finished host is left as it is");
    assert!(engine_log(&ws).is_empty(), "nothing ran again: {}", engine_log(&ws));
    // 6. Evidence of another run under this request is not this run's.
    let mut s = r.clone();
    s["job_id"] = json!(a.job_id + 1000);
    s["result"]["status"] = "ok".into();
    write_json(&summary_path(&ws, "kakapo", "recov0000006"), &s).unwrap();
    conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![a.job_id]).unwrap();
    assert_eq!(get_apply(&ws, &conn, "kakapo").1["state"], "unknown");
}

/// A live process that is not this test or its ancestors, to hold a lease as another program would.
fn other_process() -> (std::process::Child, i64, i64) {
    let child = std::process::Command::new("sleep").arg("60").spawn().unwrap();
    let pid = child.id() as i64;
    let ticks = crate::proc_util::read_proc_stat(pid).unwrap().start_ticks;
    (child, pid, ticks)
}

fn hand_to(conn: &Connection, seq: i64, pid: i64, ticks: i64) {
    conn.execute("UPDATE resource_tickets SET pid = ?1, pid_start_ticks = ?2 WHERE seq = ?3", params![pid, ticks, seq]).unwrap();
}

#[test]
fn the_reservation_closes_the_gap_between_the_check_and_the_job() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let (mut other, pid, ticks) = other_process();
    // The server's check found kakapo free and queued the job; before it starts, another run takes
    // kakapo exclusively. The job's in-use source still says free (it is the server's earlier view).
    let args = launched(&ws, &conn, &["kakapo"], &["scraps"], "race00000001", false);
    let theirs = crate::resource::acquire_ticket(&ws, &mut conn, &["kakapo".into()], true, false, 0, Some(600), false, 30, "codex", "an exclusive run").unwrap().unwrap();
    hand_to(&conn, theirs.ticket_seq, pid, ticks);
    run_apply(&ws, &mut conn, &args, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "race00000001")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["skip_reason"].as_str()), (Some("skipped"), Some("lease_busy")), "{r}");
    assert!(engine_log(&ws).is_empty(), "nothing was contacted");
    crate::resource::release_ticket(&mut conn, theirs.ticket_seq).unwrap();
    // Held: a non-exclusive gate on kakapo's lock, and no exclusive run can start there until it goes.
    let Reserve::Held(mine) = reserve(&ws, &mut conn, "kakapo", 600, "operator-ui", "host-gc-test", &mut |_: &[i64]| Ok(free_map(&ws))).unwrap() else { panic!("not reserved") };
    let (gate, excl, res): (i64, i64, String) = conn.query_row("SELECT is_gate, exclusive, resources_json FROM resource_tickets WHERE seq = ?1", params![mine.seq], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    assert_eq!((gate, excl, res.as_str()), (1, 0, "[\"kakapo\"]"));
    hand_to(&conn, mine.seq, pid, ticks);
    let blocked = crate::resource::acquire_ticket(&ws, &mut conn, &["kakapo".into()], true, false, 0, Some(600), false, 30, "codex", "an exclusive run").unwrap();
    assert!(blocked.is_err(), "an exclusive run waits for the cleanup's reservation");
    // One Spark's reservation holds the Sparks' serving lock: another Spark's cleanup waits for it.
    let Reserve::Held(spark) = reserve(&ws, &mut conn, "ostrich", 600, "operator-ui", "host-gc-test", &mut |_: &[i64]| Ok(free_map(&ws))).unwrap() else { panic!("not reserved") };
    hand_to(&conn, spark.seq, pid, ticks);
    assert!(matches!(reserve(&ws, &mut conn, "dodo", 600, "operator-ui", "host-gc-test", &mut |_: &[i64]| Ok(free_map(&ws))).unwrap(), Reserve::Refused(u) if u.reason.as_deref() == Some("lease_busy")));
    release(&mut conn, mine);
    release(&mut conn, spark);
    assert_eq!(held_tickets(&conn), 0);
    // Checked before every step with its own lease left out: busy between steps, it stops there.
    let args = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], "race00000002", false);
    let mut seen: Vec<Vec<i64>> = Vec::new();
    run_apply(&ws, &mut conn, &args, &eng, &mut |ignore: &[i64]| {
        seen.push(ignore.to_vec());
        if seen.len() >= 3 { Ok(with_used(&ws, "kakapo", "exclusive_held")) } else { Ok(free_map(&ws)) }
    })
    .unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "race00000002")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["steps"][0]["status"].as_str(), r["steps"][1]["status"].as_str()), (Some("partial_error"), Some("ok"), Some("skipped")), "{r}");
    assert!(!engine_log(&ws).contains("build-caches"), "the step after the host became busy never ran");
    assert!(seen[0].is_empty() && !seen[1].is_empty() && seen[2] == seen[1], "{seen:?}");
    assert_eq!(held_tickets(&conn), 0);
    // This host: the same before each of its own steps.
    let local = local_host(&ws);
    let old = std::time::SystemTime::now() - Duration::from_secs(10 * 3600);
    let d = ws.work_dir.join("scratch").join("old-race");
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("f"), b"x").unwrap();
    std::fs::File::options().write(true).open(d.join("f")).unwrap().set_modified(old).unwrap();
    std::fs::File::open(&d).unwrap().set_modified(old).unwrap();
    let args = launched(&ws, &conn, &[local.as_str()], &["tmp", "kache"], "race00000003", false);
    let mut n = 0;
    run_apply(&ws, &mut conn, &args, &eng, &mut |_: &[i64]| {
        n += 1;
        if n >= 3 { Ok(with_used(&ws, &local, "exclusive_held")) } else { Ok(free_map(&ws)) }
    })
    .unwrap();
    let r = read_json(&summary_path(&ws, &local, "race00000003")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["steps"][1]["key"].as_str(), r["steps"][1]["status"].as_str()), (Some("partial_error"), Some("native_kache"), Some("skipped")), "{r}");
    let _ = other.kill();
    let _ = other.wait();
}

#[test]
fn the_snapshot_section_stays_small_while_running_and_in_use() {
    let (_tmp, ws, conn) = scratch(true);
    let args = launched(&ws, &conn, &["dodo"], &["scraps", "build_caches"], "snap00000001", false);
    write_json(&progress_path(&ws, "dodo", "snap00000001"), &json!({ "host": "dodo", "request_id": "snap00000001", "job_id": args.job_id, "step_started": now_iso(), "steps": [] })).unwrap();
    write_json(&classes_path(&ws, "dodo"), &json!({ "applicable_classes": ["scraps", "build-caches"], "present_build_caches": ["kache/aarch64-unknown-linux-gnu", "sccache-very-long-name", "jit-cache-store", "cargo-home", "export-cache"] })).unwrap();
    let mut map = with_used(&ws, "dodo", "serving_lock_held");
    map.get_mut("dodo").unwrap().holder = Some("ü".repeat(200));
    let s = snapshot_section(&ws, &conn, Ok(map));
    let v = &s["dodo"];
    assert!(serde_json::to_vec(v).unwrap().len() <= HOST_SECTION_MAX, "{} bytes: {v}", serde_json::to_vec(v).unwrap().len());
    assert_eq!((v["state"].as_str(), v["in_use"].as_bool(), v["in_use_reason"].as_str(), v["job_id"].as_i64()), (Some("running"), Some(true), Some("serving_lock_held"), Some(args.job_id)));
    assert_eq!(v["running_scopes"], json!(["scraps", "build_caches"]));
}

#[test]
fn a_running_cleanup_is_busy_and_the_newest_record_is_found_by_its_time() {
    let (_tmp, ws, conn) = scratch(true);
    let args = launched(&ws, &conn, &["kakapo"], &["scraps"], "busy00000001", false);
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("launched") };
    let (s, v) = post_run(&ws, &conn, "kakapo", &json!({ "kinds": ["scraps"], "request_id": "busy00000002" }), None, &mut launch);
    assert_eq!((s, v["code"].as_str(), v["job_id"].as_i64()), (409, Some("busy"), Some(args.job_id)));
    // Two records made in the same second: the later job is the newer.
    let t = "2026-12-11T00:00:00Z";
    for (rid, job) in [("tie000000009", 9), ("tie000000005", 5)] {
        let mut m = meta_for("maxq", rid, "j", &["scraps".into()], 3, None, None, None, 3600, false);
        m.created_at = t.into();
        m.job_id = Some(job);
        write_json(&meta_path(&ws, "maxq", rid), &m).unwrap();
    }
    assert_eq!(newest_of(Records::load(&ws).metas(&ws, "maxq").unwrap()).unwrap().request_id, "tie000000009");
    // No engine configured: another host's cleanup and preview say so.
    let (_t2, ws2, conn2) = scratch(false);
    for what in ["run", "plan"] {
        let body = json!({ "kinds": ["scraps"], "request_id": "abcdefgh0001" });
        let (s, v) = if what == "run" {
            post_run(&ws2, &conn2, "kakapo", &body, None, &mut launch)
        } else {
            post_plan(&ws2, "kakapo", &body, &mut launch, false)
        };
        assert_eq!((s, v["code"].as_str()), (503, Some("fleet_unavailable")), "{what}");
    }
}

#[test]
fn records_that_cannot_be_read_block_every_mutation() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("launched") };
    let body = json!({ "kinds": ["scraps"], "older_than_hours": 3, "request_id": "unread000002" });
    // A meta that is not JSON: not "no cleanup".
    std::fs::create_dir_all(dir(&ws)).unwrap();
    std::fs::write(meta_path(&ws, "kakapo", "unread000001"), "{ not json").unwrap();
    assert!(read_meta(&ws, "kakapo", "unread000001").is_err() && newest_run(&ws, &conn, "kakapo").is_err());
    let (s, v) = post_run(&ws, &conn, "kakapo", &body, None, &mut launch);
    assert_eq!((s, v["code"].as_str()), (503, Some("state_unknown")), "{v}");
    assert_eq!(get_apply(&ws, &conn, "kakapo").0, 503);
    let snap = snapshot_section(&ws, &conn, Ok(free_map(&ws)));
    assert_eq!((snap["kakapo"]["in_use"].as_bool(), snap["kakapo"]["in_use_reason"].as_str()), (Some(true), Some("state_unknown")));
    {
        let mut calls = Calls::new();
        let mut rec = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> { calls.push((name.to_string(), cmd, max)); Ok(add_job(&conn, name, "running")) };
        let (s, v) = post_batch(&ws, &conn, &json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "unreadall001" }), None, &mut rec, &mut |_: &[i64]| Ok(free_map(&ws)));
        let k = v["hosts"].as_array().unwrap().iter().find(|r| r["host"] == "kakapo").unwrap().clone();
        assert_eq!((s, k["state"].as_str(), k["reason"].as_str()), (200, Some("busy"), Some("state_unknown")), "{v}");
        assert!(calls.iter().all(|c| !c.1.join(" ").contains("--host kakapo")), "no job for a host whose records cannot be read");
    }
    reconcile(&ws, &conn);
    assert_eq!(std::fs::read_to_string(meta_path(&ws, "kakapo", "unread000001")).unwrap(), "{ not json", "never rewritten from a guess");
    std::fs::remove_file(meta_path(&ws, "kakapo", "unread000001")).unwrap();
    // A batch record that is not readable: no batch starts and none is reported.
    std::fs::write(batch_path(&ws, "unreadall002"), "[]").unwrap();
    assert_eq!(get_batch(&ws, &conn).0, 503);
    assert_eq!(post_batch(&ws, &conn, &json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "unreadall003" }), None, &mut launch, &mut |_: &[i64]| Ok(free_map(&ws))).1["code"], "state_unknown");
    std::fs::remove_file(batch_path(&ws, "unreadall002")).unwrap();
    // A progress file that cannot be read: the cleanup may still be going, so the host is busy.
    let a = launched(&ws, &conn, &["maxq"], &["scraps"], "unread000003", false);
    conn.execute("UPDATE jobs SET status = 'failed' WHERE id = ?1", params![a.job_id]).unwrap();
    std::fs::write(progress_path(&ws, "maxq", "unread000003"), "\u{0}\u{1}").unwrap();
    assert_eq!(get_apply(&ws, &conn, "maxq").1["state"], "unknown");
    let (s, v) = post_run(&ws, &conn, "maxq", &json!({ "kinds": ["scraps"], "request_id": "unread000004" }), None, &mut launch);
    assert_eq!((s, v["code"].as_str()), (409, Some("busy")), "{v}");
    // The job refuses a record it cannot read, before anything runs.
    conn.execute("UPDATE jobs SET status = 'running' WHERE id = ?1", params![a.job_id]).unwrap();
    assert!(run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).is_err());
    no_trace(&ws, &conn);
    // The jobs table cannot be read (here: gone): not "no job".
    conn.execute_batch("ALTER TABLE jobs RENAME TO jobs_away").unwrap();
    let (s, v) = post_run(&ws, &conn, "kakapo", &body, None, &mut launch);
    assert_eq!((s, v["code"].as_str()), (503, Some("state_unknown")), "{v}");
    conn.execute_batch("ALTER TABLE jobs_away RENAME TO jobs").unwrap();
}

/// Locks shaped like the real cluster's: this host's GPU (left out), build, export and gate locks;
/// the Sparks' shared serving lock; emu with its own lock too (like rhea); maxq's device lock and
/// its pressure-checked build lock.
fn cluster_locks(maxq_device_reserved: bool, kakapo_reserved: bool) -> String {
    format!(
        "\n[resources]\norder = [\"sparks\", \"gpu0\", \"emu\", \"kakapo\", \"maxq\", \"maxq-build\", \"build\", \"export-mem\", \"cpu-gate\"]\n\
         \n[resources.definitions.gpu0]\ncapacity = 1\ngc_reserve = false\n\
         \n[resources.definitions.build]\ncapacity = 5\n\
         \n[resources.definitions.export-mem]\ncapacity = 1\n\
         \n[resources.definitions.cpu-gate]\ncapacity = 3\n\
         \n[resources.definitions.sparks]\ncapacity = 1\nhosts = [\"ostrich\", \"dodo\", \"emu\"]\n\
         \n[resources.definitions.emu]\ncapacity = 1\nssh_host = \"emu\"\n\
         \n[resources.definitions.kakapo]\ncapacity = 3\nssh_host = \"kakapo\"\ngc_reserve = {kakapo_reserved}\n\
         \n[resources.definitions.maxq]\ncapacity = 1\nssh_host = \"maxq\"\ngc_reserve = {maxq_device_reserved}\n\
         \n[resources.definitions.maxq-build]\ncapacity = 3\nssh_host = \"maxq\"\npressure_check = true\n"
    )
}

#[test]
fn the_reservation_covers_the_hosts_whole_conflict_domain() {
    let (_tmp, ws, mut conn) = scratch_with(true, &cluster_locks(false, true));
    let local = local_host(&ws);
    let locks = |h: &str| reservation_locks(&ws, h).map_err(|u| u.reason);
    let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(locks(&local), Ok((v(&["build", "export-mem", "cpu-gate"]), false)), "every lock of this host but its GPU");
    assert_eq!(locks("emu"), Ok((v(&["sparks", "emu"]), false)), "a Spark with its own lock: its conflict group too");
    assert_eq!(locks("ostrich"), Ok((v(&["sparks"]), false)));
    assert_eq!(locks("kakapo"), Ok((v(&["kakapo"]), false)));
    assert_eq!(locks("maxq"), Ok((v(&["maxq-build"]), true)), "the device lock left out; the pressure-checked lock alone");
    // A domain that cannot be held as one ticket, or without the host's own lock: refused, never narrowed.
    let (_t2, ws2, _c2) = scratch_with(true, &cluster_locks(true, false));
    assert_eq!(reservation_locks(&ws2, "maxq").map(|_| ()).map_err(|u| u.reason), Err(Some("lock_config".into())));
    assert_eq!(reservation_locks(&ws2, "kakapo").map(|_| ()).map_err(|u| u.reason), Err(Some("lock_config".into())));
    let (_t3, ws3, _c3) = scratch_with(true, "\n[resources.definitions.build]\ncapacity = 5\n");
    assert_eq!(reservation_locks(&ws3, "kakapo").map(|_| ()).map_err(|u| u.reason), Err(Some("no_host_lock".into())));
    // Held for emu: one gate ticket on sparks and emu, so a serving run on any Spark, or work on emu, waits.
    let (mut other, pid, ticks) = other_process();
    let Reserve::Held(r) = reserve(&ws, &mut conn, "emu", 600, "operator-ui", "host-gc-test", &mut |_: &[i64]| Ok(free_map(&ws))).unwrap() else { panic!("not reserved") };
    assert_eq!((r.locks.clone(), r.hand_over), (v(&["sparks", "emu"]), false), "one-slot locks: held is exclusive, nothing is handed over");
    hand_to(&conn, r.seq, pid, ticks);
    for lock in ["sparks", "emu"] {
        let t = crate::resource::acquire_ticket(&ws, &mut conn, &[lock.into()], false, false, 0, Some(600), false, 30, "codex", "a serving run").unwrap();
        assert!(t.is_err(), "{lock} was granted while emu's cleanup holds its domain");
    }
    release(&mut conn, r);
    let Reserve::Held(r) = reserve(&ws, &mut conn, &local, 600, "operator-ui", "host-gc-test", &mut |_: &[i64]| Ok(free_map(&ws))).unwrap() else { panic!("not reserved") };
    assert!(r.hand_over, "build and cpu-gate have spare slots: a build-cache removal is handed over");
    hand_to(&conn, r.seq, pid, ticks);
    let gpu = crate::resource::acquire_ticket(&ws, &mut conn, &["gpu0".into()], true, false, 0, Some(600), false, 30, "codex", "a GPU run").unwrap();
    assert!(gpu.is_ok(), "the GPU is not part of a cleanup's domain");
    crate::resource::release_ticket(&mut conn, gpu.unwrap().ticket_seq).unwrap();
    release(&mut conn, r);
    let _ = other.kill();
    let _ = other.wait();
}

#[test]
fn a_handed_over_removal_must_have_been_covered_by_the_engines_own_lease() {
    let (_tmp, ws, mut conn) = scratch(true);
    let mut eng = engine(&ws);
    eng.check_hand_over = true;
    // kakapo's lock has spare slots: its build-cache removal is handed over. The fake engine takes
    // no lease, so the removal ran without the domain reserved: that is an error, said as such.
    let a = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], "hand00000001", false);
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "hand00000001")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["steps"][1]["status"].as_str()), (Some("partial_error"), Some("error")), "{r}");
    assert!(r.to_string().contains("did not cover all of kakapo"), "{r}");
    // The engine's exclusive ticket under this job, granted during the removal: covered.
    let b = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], "hand00000002", false);
    conn.execute(
        "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, job_id, granted_at, created_at)
         VALUES ('[\"kakapo\"]', 1, 0, 'released', 1, 1, 'operator-ui', 'cache-gc apply', ?1, '2099-01-01T00:00:00Z', '2099-01-01T00:00:00Z')",
        params![b.job_id],
    )
    .unwrap();
    run_apply(&ws, &mut conn, &b, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "hand00000002")).unwrap()["result"]["status"], "ok");
    assert!(engine_lease_covered(&conn, b.job_id, "2026-01-01T00:00:00Z", &["kakapo".into()]).unwrap());
    assert!(!engine_lease_covered(&conn, b.job_id, "2026-01-01T00:00:00Z", &["kakapo".into(), "build".into()]).unwrap());
    assert!(!engine_lease_covered(&conn, a.job_id, "2026-01-01T00:00:00Z", &["kakapo".into()]).unwrap(), "another job's lease is not this one's");
    // One-slot locks are not handed over: the Sparks' removal needs no engine ticket of its own.
    let c = launched(&ws, &conn, &["ostrich"], &["scraps", "build_caches"], "hand00000003", false);
    run_apply(&ws, &mut conn, &c, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "ostrich", "hand00000003")).unwrap()["result"]["status"], "ok");
    assert_eq!(held_tickets(&conn), 0);
}

#[test]
fn only_the_running_job_itself_may_act() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let a = launched(&ws, &conn, &["kakapo"], &["scraps"], "self00000001", false);
    let refused = |conn: &mut Connection, a: &ApplyArgs, why: &str| {
        let e = run_apply(&ws, conn, a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).err().unwrap_or_else(|| panic!("{why} ran"));
        assert!(format!("{e:#}").contains("nothing was run"), "{why}: {e:#}");
        no_trace(&ws, conn);
    };
    for status in ["queued", "succeeded", "stopped"] {
        conn.execute("UPDATE jobs SET status = ?1 WHERE id = ?2", params![status, a.job_id]).unwrap();
        refused(&mut conn, &a, status);
    }
    conn.execute("UPDATE jobs SET status = 'running' WHERE id = ?1", params![a.job_id]).unwrap();
    let mut b = ApplyArgs { unit: Some("peerswarm-other.service".into()), ..launched(&ws, &conn, &["kakapo"], &["scraps"], "self00000002", false) };
    refused(&mut conn, &b, "another unit");
    b.unit = None;
    refused(&mut conn, &b, "no unit");
    let (mut other, pid, ticks) = other_process();
    conn.execute("UPDATE jobs SET pid = ?1, pid_start_ticks = ?2 WHERE id = ?3", params![pid, ticks, a.job_id]).unwrap();
    refused(&mut conn, &a, "a process that is not this one or an ancestor");
    conn.execute("UPDATE jobs SET pid = NULL, pid_start_ticks = NULL WHERE id = ?1", params![a.job_id]).unwrap();
    refused(&mut conn, &a, "no recorded process");
    let _ = other.kill();
    let _ = other.wait();
    // Recorded and running as this process: it runs, and run again it does not run twice.
    let me = std::process::id() as i64;
    conn.execute("UPDATE jobs SET pid = ?1, pid_start_ticks = ?2 WHERE id = ?3", params![me, crate::proc_util::read_proc_stat(me).unwrap().start_ticks, a.job_id]).unwrap();
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let first = read_json(&summary_path(&ws, "kakapo", "self00000001")).unwrap();
    let calls = engine_log(&ws).lines().count();
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!((read_json(&summary_path(&ws, "kakapo", "self00000001")).unwrap(), engine_log(&ws).lines().count()), (first, calls));
}

#[test]
fn a_preview_typed_at_a_terminal_takes_no_lease_and_a_crashed_batch_settles() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let out = plan_path(&ws, "ostrich");
    let tickets = |conn: &Connection| -> i64 { conn.query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0)).unwrap() };
    let before = tickets(&conn);
    let mut calls = 0;
    run_preview(&ws, &mut conn, "ostrich", &["scraps".into()], 3, &eng, &actor(&ws), &out, None, false, &mut |_: &[i64]| { calls += 1; Ok(free_map(&ws)) }).unwrap();
    assert_eq!((calls, tickets(&conn)), (1, before), "checked once for use, and no ticket the engine could take for a serving lock");
    let mut calls = 0;
    run_preview(&ws, &mut conn, "ostrich", &["scraps".into()], 3, &eng, &actor(&ws), &out, Some(1), false, &mut |_: &[i64]| { calls += 1; Ok(free_map(&ws)) }).unwrap();
    assert!(calls >= 3 && tickets(&conn) == before + 1 && held_tickets(&conn) == 0, "the dashboard's preview job reserves the host");
    assert!(matches!(cli_args(&ws, CliArgs { host: Some("ostrich".into()), kinds: vec!["scraps".into()], older_than_hours: Some(3), actor: Some("operator".into()), out: Some(out.clone()), ..Default::default() }), Ok(CliRun::Preview { job: None, .. })));
    // A batch stopped inside its launch loop: a host whose launch failed settles to launch_failed,
    // never stays queued; one whose own launch could still be under way leaves the batch for later.
    let mut m = meta_for("kakapo", "settle000001", "host-gc-apply-kakapo-settle000001", &["scraps".into()], 3, Some("settle000001"), None, Some(SESSION), 3600, false);
    m.state = "launch_failed".into();
    m.error = Some("systemd-run failed".into());
    write_json(&meta_path(&ws, "kakapo", "settle000001"), &m).unwrap();
    let row = |h: &str| json!({ "host": h, "group": null, "state": "queued", "job_id": null });
    write_json(&batch_path(&ws, "settle000001"), &json!({ "batch_id": "settle000001", "scopes": ["scraps"], "older_than_hours": 3, "started_at": "2020-01-01T00:00:00Z", "status": "launching", "hosts": [row("kakapo")] })).unwrap();
    reconcile(&ws, &conn);
    let b = read_json(&batch_path(&ws, "settle000001")).unwrap();
    assert_eq!((b["status"].as_str(), b["hosts"][0]["state"].as_str(), b["hosts"][0]["error"].as_str()), (Some("launched"), Some("launch_failed"), Some("systemd-run failed")), "{b}");
    let m = meta_for("maxq", "settle000002", "host-gc-apply-maxq-settle000002", &["scraps".into()], 3, Some("settle000002"), None, Some(SESSION), 3600, false);
    write_json(&meta_path(&ws, "maxq", "settle000002"), &m).unwrap();
    write_json(&batch_path(&ws, "settle000002"), &json!({ "batch_id": "settle000002", "scopes": ["scraps"], "older_than_hours": 3, "started_at": "2020-01-01T00:00:00Z", "status": "launching", "hosts": [row("maxq")] })).unwrap();
    reconcile(&ws, &conn);
    assert_eq!(read_json(&batch_path(&ws, "settle000002")).unwrap()["status"], "launching", "its host's own launch may still be under way");
}

#[test]
fn records_that_cannot_be_read_stay_unknown_past_the_run_limit() {
    let (_tmp, ws, conn) = scratch(true);
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("launched") };
    // A cleanup long past its run limit whose progress file cannot be read: still unknown, still
    // blocking. Time never turns "cannot be read" into "not there".
    let a = launched(&ws, &conn, &["kakapo"], &["scraps"], "limit0000001", false);
    let mut m = read_meta(&ws, "kakapo", "limit0000001").unwrap().unwrap();
    m.created_at = "2020-01-01T00:00:00Z".into();
    m.max_run_secs = 60;
    write_json(&meta_path(&ws, "kakapo", "limit0000001"), &m).unwrap();
    conn.execute("UPDATE jobs SET status = 'failed' WHERE id = ?1", params![a.job_id]).unwrap();
    std::fs::write(progress_path(&ws, "kakapo", "limit0000001"), "{ torn").unwrap();
    let v = get_apply(&ws, &conn, "kakapo").1;
    assert_eq!(v["state"], "unknown", "{v}");
    let body = json!({ "kinds": ["scraps"], "older_than_hours": 3, "request_id": "limit0000002" });
    let (s, v) = post_run(&ws, &conn, "kakapo", &body, None, &mut launch);
    assert_eq!((s, v["code"].as_str()), (409, Some("busy")), "{v}");
    let mut calls = Calls::new();
    let mut rec = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> { calls.push((name.to_string(), cmd, max)); Ok(add_job(&conn, name, "running")) };
    let (_, v) = post_batch(&ws, &conn, &json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "limitall0001" }), None, &mut rec, &mut |_: &[i64]| Ok(free_map(&ws)));
    let k = v["hosts"].as_array().unwrap().iter().find(|r| r["host"] == "kakapo").unwrap().clone();
    assert_eq!(k["state"], "busy", "{v}");
    assert!(calls.iter().all(|c| !c.1.join(" ").contains("--host kakapo")));
    let snap = snapshot_section(&ws, &conn, Ok(free_map(&ws)));
    assert_eq!((snap["kakapo"]["in_use"].as_bool(), snap["kakapo"]["in_use_reason"].as_str()), (Some(true), Some("state_unknown")), "{snap}");
    // Readable again and settled: the host is free.
    std::fs::remove_file(progress_path(&ws, "kakapo", "limit0000001")).unwrap();
    assert_eq!(get_apply(&ws, &conn, "kakapo").1["state"], "failed");
}

#[test]
fn build_caches_are_handed_over_only_to_a_lease_that_covers_the_whole_domain() {
    let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let sorted = |mut x: Vec<String>| { x.sort(); x };
    // The engine's exclusive build-lock set, by its own rule, on a layout like the cluster's.
    let (_t, ws, _c) = scratch_with(true, &cluster_locks(false, true));
    let local = local_host(&ws);
    assert_eq!(engine_build_locks(&ws, &local).map(sorted), Some(v(&["build", "cpu-gate", "export-mem"])));
    assert_eq!(engine_build_locks(&ws, "maxq"), Some(v(&["maxq-build"])));
    assert_eq!(engine_build_locks(&ws, "kakapo"), Some(v(&["kakapo"])));
    assert_eq!(engine_build_locks(&ws, "emu"), Some(v(&["emu"])));
    // Go-live layout (GPU and maxq device locks left out): every handed-over domain is covered.
    for h in [local.as_str(), "maxq", "kakapo"] {
        let (d, _) = reservation_locks(&ws, h).unwrap();
        let e = engine_build_locks(&ws, h).unwrap();
        assert!(d.iter().all(|l| e.contains(l)), "{h}: {d:?} not in {e:?}");
    }

    // A domain the engine's lease would not cover: refused while held, before anything is removed.
    let extra = format!("{LOCKS}\n[resources.definitions.kakapo-gpu]\ncapacity = 2\nssh_host = \"kakapo\"\n\n[resources.definitions.gpu1]\ncapacity = 1\n");
    let (_tmp, ws, mut conn) = scratch_with(true, &extra);
    let eng = engine(&ws);
    let local = local_host(&ws);
    assert_eq!(reservation_locks(&ws, "kakapo").unwrap().0, v(&["kakapo", "kakapo-gpu"]));
    let a = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], "cover0000001", false);
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "cover0000001")).unwrap()["result"].clone();
    assert_eq!((r["steps"][0]["status"].as_str(), r["steps"][1]["status"].as_str()), (Some("ok"), Some("error")), "{r}");
    assert!(r.to_string().contains("would not cover kakapo-gpu"), "{r}");
    assert!(!engine_log(&ws).lines().any(|l| l.contains("--class build-caches") && l.contains("--apply")), "the engine never removed build caches: {}", engine_log(&ws));
    assert_eq!(held_tickets(&conn), 0);
    // The coordinator with a GPU still reserved: its build caches are refused the same way.
    let _ = std::fs::remove_file(ws.repo_root.join("scripts").join("calls.log"));
    let b = launched(&ws, &conn, &[&local], &["build_caches"], "cover0000002", false);
    run_apply(&ws, &mut conn, &b, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, &local, "cover0000002")).unwrap()["result"].clone();
    assert!(r.to_string().contains("would not cover gpu1"), "{r}");
    assert!(!engine_log(&ws).lines().any(|l| l.contains("--apply")), "{}", engine_log(&ws));

    // Covered: handed over, and the engine is told the whole domain it must hold.
    let (_tmp2, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let c = launched(&ws, &conn, &["kakapo"], &["build_caches"], "cover0000003", false);
    run_apply(&ws, &mut conn, &c, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let req = std::fs::read_to_string(ws.repo_root.join("scripts").join("required.log")).unwrap_or_default();
    assert!(req.lines().any(|l| l.starts_with("kakapo ") && l.contains("--apply")) && !req.contains("--plan "), "{req}");
    // One-slot locks are kept, never handed over: nothing to tell.
    let d = launched(&ws, &conn, &["ostrich"], &["build_caches"], "cover0000004", false);
    run_apply(&ws, &mut conn, &d, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let req = std::fs::read_to_string(ws.repo_root.join("scripts").join("required.log")).unwrap_or_default();
    assert!(!req.contains("ostrich"), "{req}");
}

/// The live cluster's hosts and locks (peerswarm.toml), with the go-live `gc_reserve = false` on
/// maxq, gpu0 and gpu1.
const CLUSTER_HOSTS: [(&str, &str); 9] = [("maxq", "quant-and-cpu-gate"), ("kakapo", "lan-build-seed"), ("cassowary", "lan-build-seed"), ("ostrich", "spark-rank-0"),
    ("dodo", "spark-rank-1"), ("emu", "spark-rank-2"), ("kiwi", "spark-rank-3"), ("rhea", "spark-rank-4"), ("moa", "spark-rank-5")];
const CLUSTER_LOCKS: &str = "\n[resources]\norder = [\"sparks\", \"gpu0\", \"gpu1\", \"rhea\", \"moa\", \"kakapo\", \"cassowary\", \"maxq\", \"maxq-build\", \"build\", \"export-mem\", \"cpu-gate\"]\n\
\n[resources.definitions.sparks]\ncapacity = 1\nhosts = [\"ostrich\", \"dodo\", \"emu\", \"kiwi\", \"rhea\", \"moa\"]\n\
\n[resources.definitions.gpu0]\ncapacity = 1\ngc_reserve = false\n\
\n[resources.definitions.gpu1]\ncapacity = 1\ngc_reserve = false\n\
\n[resources.definitions.rhea]\ncapacity = 1\nssh_host = \"rhea\"\n\
\n[resources.definitions.moa]\ncapacity = 1\nssh_host = \"moa\"\n\
\n[resources.definitions.kakapo]\ncapacity = 3\nssh_host = \"kakapo\"\n\
\n[resources.definitions.cassowary]\ncapacity = 3\nssh_host = \"cassowary\"\n\
\n[resources.definitions.maxq]\ncapacity = 1\nssh_host = \"maxq\"\ngc_reserve = false\n\
\n[resources.definitions.maxq-build]\ncapacity = 3\nssh_host = \"maxq\"\ndefault_build_jobs = 8\npressure_check = true\n\
\n[resources.definitions.build]\ncapacity = 5\n\
\n[resources.definitions.export-mem]\ncapacity = 1\n\
\n[resources.definitions.cpu-gate]\ncapacity = 3\n";

#[test]
fn the_live_cluster_layout_reserves_every_host_and_hands_over_only_covered_domains() {
    let (_tmp, ws, mut conn) = scratch_hosts(true, &CLUSTER_HOSTS, CLUSTER_LOCKS);
    let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let local = local_host(&ws);
    let expect: Vec<(String, Vec<String>, bool, bool)> = vec![
        (local.clone(), v(&["build", "export-mem", "cpu-gate"]), false, true),
        ("maxq".into(), v(&["maxq-build"]), true, true),
        ("kakapo".into(), v(&["kakapo"]), false, true),
        ("cassowary".into(), v(&["cassowary"]), false, true),
        ("ostrich".into(), v(&["sparks"]), false, false),
        ("dodo".into(), v(&["sparks"]), false, false),
        ("emu".into(), v(&["sparks"]), false, false),
        ("kiwi".into(), v(&["sparks"]), false, false),
        ("rhea".into(), v(&["sparks", "rhea"]), false, false),
        ("moa".into(), v(&["sparks", "moa"]), false, false),
    ];
    assert_eq!(fleet_hosts(&ws).len(), 10);
    for (h, locks, pressured, hand_over) in &expect {
        assert_eq!(reservation_locks(&ws, h).map_err(|u| u.reason), Ok((locks.clone(), *pressured)), "{h}");
        if *pressured {
            // A pressure-checked lock is probed over SSH when it is taken: its one lock is checked
            // above, and no ticket is taken here.
            continue;
        }
        let Reserve::Held(r) = reserve(&ws, &mut conn, h, 600, "operator-ui", "host-gc-test", &mut |_: &[i64]| Ok(free_map(&ws))).unwrap() else { panic!("{h} not reserved") };
        assert_eq!((&r.locks, r.hand_over), (locks, *hand_over), "{h}");
        let held: String = conn.query_row("SELECT resources_json FROM resource_tickets WHERE seq = ?1", params![r.seq], |x| x.get(0)).unwrap();
        assert_eq!(serde_json::from_str::<Vec<String>>(&held).unwrap(), *locks, "{h}: one ticket on the whole domain");
        release(&mut conn, r);
    }
    for (h, locks, _, hand_over) in &expect {
        if *hand_over {
            let e = engine_build_locks(&ws, h).unwrap_or_default();
            assert!(locks.iter().all(|l| e.contains(l)), "{h}: the engine's exclusive lease {e:?} covers {locks:?}");
        }
    }
    assert_eq!(held_tickets(&conn), 0);
}

#[test]
fn nothing_to_remove_keeps_the_reservation_and_a_busy_engine_is_not_a_lease_error() {
    let (_tmp, ws, mut conn) = scratch(true);
    let mut eng = engine(&ws);
    eng.check_hand_over = true;
    let local = local_host(&ws);
    let flag = |name: &str| std::fs::write(ws.repo_root.join("scripts").join(name), "").unwrap();
    let required = || std::fs::read_to_string(ws.repo_root.join("scripts").join("required.log")).unwrap_or_default();
    // The steady state: build caches with nothing old enough. No hand-over and no exclusive lease;
    // the step is ok, and this host goes on to its own kache step.
    flag(&format!("empty-{local}-build-caches-plan"));
    flag(&format!("empty-{local}-build-caches-apply"));
    let a = launched(&ws, &conn, &[&local], &["scraps", "build_caches", "kache"], "none00000001", false);
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, &local, "none00000001")).unwrap()["result"].clone();
    assert_eq!(r["status"], "ok", "{r}");
    let keys: Vec<&str> = r["steps"].as_array().unwrap().iter().map(|x| x["key"].as_str().unwrap_or("")).collect();
    assert!(keys.contains(&"native_kache") && r["steps"].as_array().unwrap().iter().all(|x| x["status"] == "ok"), "{r}");
    assert!(!r.to_string().contains("did not cover") && required().is_empty(), "{r}");
    // Found nothing, removed something anyway: never ok.
    flag("empty-kakapo-build-caches-plan");
    let b = launched(&ws, &conn, &["kakapo"], &["build_caches"], "none00000002", false);
    run_apply(&ws, &mut conn, &b, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "none00000002")).unwrap()["result"].clone();
    assert!(r["status"] != "ok" && r.to_string().contains("although the preview found none"), "{r}");
    std::fs::remove_file(ws.repo_root.join("scripts").join("empty-kakapo-build-caches-plan")).unwrap();
    // Handed over, and the engine was busy or skipped: it removed nothing and took no lease, so
    // no lease warning.
    for (st, rid) in [("lock_busy", "none00000003"), ("skipped", "none00000004")] {
        std::fs::write(ws.repo_root.join("scripts").join("st-kakapo-build-caches-apply"), st).unwrap();
        let c = launched(&ws, &conn, &["kakapo"], &["build_caches"], rid, false);
        run_apply(&ws, &mut conn, &c, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
        let r = read_json(&summary_path(&ws, "kakapo", rid)).unwrap()["result"].clone();
        assert!(!r.to_string().contains("did not cover"), "{st}: {r}");
        assert_eq!(r["removed_total"].as_u64().unwrap_or(0), 0, "{st}: {r}");
    }
    assert_eq!(held_tickets(&conn), 0);
    // One exclusive ticket must hold the whole domain: two tickets with a part each do not.
    let ins = |locks: &str| conn.execute(
        "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, job_id, granted_at, created_at)
         VALUES (?1, 1, 0, 'released', 1, 1, 'operator-ui', 'cache-gc apply', 4242, '2099-01-01T00:00:00Z', '2099-01-01T00:00:00Z')",
        params![locks],
    ).unwrap();
    ins("[\"build\"]");
    ins("[\"cpu-gate\"]");
    let both = vec!["build".to_string(), "cpu-gate".to_string()];
    assert!(!engine_lease_covered(&conn, 4242, "2026-01-01T00:00:00Z", &both).unwrap());
    ins("[\"build\",\"cpu-gate\",\"export-mem\"]");
    assert!(engine_lease_covered(&conn, 4242, "2026-01-01T00:00:00Z", &both).unwrap());
}

/// A launched cleanup that may run while busy: its meta records the choice.
fn launched_busy(ws: &Workspace, conn: &Connection, hosts: &[&str], kinds: &[&str], rid: &str) -> ApplyArgs {
    let a = launched(ws, conn, hosts, kinds, rid, false);
    for h in hosts {
        let mut m = read_meta(ws, h, rid).unwrap().unwrap();
        m.allow_busy = true;
        write_json(&meta_path(ws, h, rid), &m).unwrap();
    }
    ApplyArgs { allow_busy: true, ..a }
}

#[test]
fn cleanup_all_runs_every_host_busy_or_not_unless_told_to_skip_them() {
    let (_tmp, ws, conn) = scratch(true);
    let local = local_host(&ws);
    // maxq is already cleaning; kakapo, this host and the Sparks are in use.
    let maxq_job = add_job(&conn, "host-gc-apply-maxq-earlier0001", "running");
    let mut m = meta_for("maxq", "earlier0001", "host-gc-apply-maxq-earlier0001", &["scraps".into()], 3, None, None, None, 3600, false);
    m.state = "launched".into();
    m.job_id = Some(maxq_job);
    write_json(&meta_path(&ws, "maxq", "earlier0001"), &m).unwrap();
    let mut map = with_used(&ws, "kakapo", "exclusive_held");
    for h in [local.as_str(), "ostrich", "dodo", "emu"] {
        let u = use_of(&with_used(&ws, h, "serving_lock_held"), h);
        map.get_mut(h).unwrap().in_use = u.in_use;
        map.get_mut(h).unwrap().reason = u.reason;
    }
    let mut calls = Calls::new();
    // skip_busy left out: false.
    let body = json!({ "scopes": ["scraps", "build_caches"], "older_than_hours": 3, "request_id": "allbusy00001", "confirm": "build_caches" });
    let (s, v) = {
        let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
            calls.push((name.to_string(), cmd, max));
            Ok(add_job(&conn, name, "running"))
        };
        post_batch(&ws, &conn, &body, Some("ui-0123456789abcdef"), &mut launch, &mut |_: &[i64]| Ok(map.clone()))
    };
    assert_eq!((s, v["skip_busy"].as_bool()), (200, Some(false)), "{v}");
    let row = |h: &str| v["hosts"].as_array().unwrap().iter().find(|r| r["host"] == h).cloned().unwrap();
    assert_eq!((row("maxq")["state"].as_str(), row("maxq")["job_id"].as_i64()), (Some("busy"), Some(maxq_job)), "a cleanup already running still blocks");
    for h in [local.as_str(), "kakapo"] {
        assert_eq!(row(h)["state"], "queued", "{h} runs although in use");
    }
    for h in SPARKS {
        assert_eq!((row(h)["state"].as_str(), row(h)["group"].as_str()), (Some("queued"), Some("sparks")), "the Sparks run, one after another");
        assert!(read_meta(&ws, h, "allbusy00001").unwrap().unwrap().allow_busy);
    }
    let names: Vec<&str> = calls.iter().map(|c| c.0.as_str()).collect();
    assert_eq!(names, [format!("host-gc-apply-{}-allbusy00001", slug(&local)).as_str(), "host-gc-apply-kakapo-allbusy00001", "host-gc-apply-group-sparks-allbusy00001"]);
    for c in &calls {
        assert_eq!(c.1.last().map(String::as_str), Some("--allow-busy"), "{c:?}");
    }
    assert_eq!(read_json(&batch_path(&ws, "allbusy00001")).unwrap()["skip_busy"], false);
    let (_, g) = get_batch(&ws, &conn);
    let skipped = g["hosts"].as_array().unwrap().iter().filter(|r| r["state"] == "skipped").count();
    assert_eq!((g["skip_busy"].as_bool(), g["totals"]["queued"].as_u64(), skipped), (Some(false), Some(5), 0), "{g}");
    // The same press again is the same batch; the other choice under that id is another cleanup.
    let mut refuse = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("a second launch") };
    assert_eq!(post_batch(&ws, &conn, &body, None, &mut refuse, &mut |_: &[i64]| Ok(map.clone())).1["already_received"], true);
    let mut flipped = body.clone();
    flipped["skip_busy"] = true.into();
    assert_eq!(post_batch(&ws, &conn, &flipped, None, &mut refuse, &mut |_: &[i64]| Ok(map.clone())).1["code"], "request_id_conflict");
    flipped["skip_busy"] = false.into();
    assert_eq!(post_batch(&ws, &conn, &flipped, None, &mut refuse, &mut |_: &[i64]| Ok(map.clone())).1["already_received"], true, "false is the default");
    flipped["skip_busy"] = "yes".into();
    flipped["request_id"] = "allbusy00002".into();
    assert_eq!(post_batch(&ws, &conn, &flipped, None, &mut refuse, &mut |_: &[i64]| Ok(map.clone())).1["code"], "bad_request");
    // A batch recorded before the choice existed skipped busy hosts.
    let mut old = read_json(&batch_path(&ws, "allbusy00001")).unwrap();
    old.as_object_mut().unwrap().remove("skip_busy");
    write_json(&batch_path(&ws, "allbusy00001"), &old).unwrap();
    assert_eq!(get_batch(&ws, &conn).1["skip_busy"], true);
}

#[test]
fn a_cleanup_run_while_busy_takes_no_lease_and_its_engine_is_told() {
    let (_tmp, ws, mut conn) = scratch(true);
    let mut eng = engine(&ws);
    eng.check_hand_over = true;
    let local = local_host(&ws);
    let tickets = |conn: &Connection| -> i64 { conn.query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0)).unwrap() };
    let before = tickets(&conn);
    // Every host in use; the in-use source is never asked.
    for (h, rid) in [("kakapo", "abusy0000001"), (local.as_str(), "abusy0000002"), ("ostrich", "abusy0000003")] {
        let a = launched_busy(&ws, &conn, &[h], &["scraps", "build_caches"], rid);
        run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| -> Result<InUseMap> { panic!("asked whether {h} is in use") }).unwrap();
        let r = read_json(&summary_path(&ws, h, rid)).unwrap()["result"].clone();
        assert_eq!(r["status"], "ok", "{h}: {r}");
        assert!(!r.to_string().contains("did not cover") && !r.to_string().contains("would not cover"), "{h}: {r}");
    }
    assert_eq!(tickets(&conn), before, "no reservation and no hand-over: not one ticket");
    let log = engine_log(&ws);
    assert!(log.lines().count() >= 12 && log.lines().all(|l| l.contains("--allow-busy")), "{log}");
    assert!(std::fs::read_to_string(ws.repo_root.join("scripts").join("required.log")).unwrap_or_default().is_empty(), "no lock set is required of a run while busy");
    // The job must be the cleanup recorded: a busy choice that differs refuses it before anything runs.
    let _ = std::fs::remove_file(ws.repo_root.join("scripts").join("calls.log"));
    let a = launched(&ws, &conn, &["kakapo"], &["scraps"], "abusy0000004", false);
    let e = run_apply(&ws, &mut conn, &ApplyArgs { allow_busy: true, ..a }, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap_err();
    assert!(format!("{e:#}").contains("busy choice"), "{e:#}");
    let b = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "abusy0000005");
    let e = run_apply(&ws, &mut conn, &ApplyArgs { allow_busy: false, ..b }, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap_err();
    assert!(format!("{e:#}").contains("busy choice"), "{e:#}");
    assert!(engine_log(&ws).is_empty() && held_tickets(&conn) == 0, "{}", engine_log(&ws));
    assert!(!summary_path(&ws, "kakapo", "abusy0000004").exists() && !summary_path(&ws, "kakapo", "abusy0000005").exists());
}

#[test]
fn an_engine_report_must_carry_the_busy_choice_it_was_given() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let bad = |what: &str| std::fs::write(ws.repo_root.join("scripts").join("bad-kakapo-scraps-plan"), what).unwrap();
    // Asked to run while busy, the report says it did not: not this run's report, nothing removed.
    bad("busy");
    let a = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "breport00001");
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "breport00001")).unwrap()["result"].clone();
    assert!(r["status"] == "error" && r.to_string().contains("busy choice"), "{r}");
    assert!(!engine_log(&ws).contains("--apply"), "{}", engine_log(&ws));
    // Not asked, the report says it ran while busy: refused the same way.
    let b = launched(&ws, &conn, &["kakapo"], &["scraps"], "breport00002", false);
    run_apply(&ws, &mut conn, &b, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "breport00002")).unwrap()["result"].clone();
    assert!(r["status"] == "error" && r.to_string().contains("busy choice"), "{r}");
    // Not asked, and an engine from before --allow-busy says nothing (null): accepted.
    std::fs::remove_file(ws.repo_root.join("scripts").join("bad-kakapo-scraps-plan")).unwrap();
    let c = launched(&ws, &conn, &["kakapo"], &["scraps"], "breport00003", false);
    run_apply(&ws, &mut conn, &c, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "breport00003")).unwrap()["result"]["status"], "ok");
}

#[test]
fn a_preview_and_a_scan_run_while_busy_take_no_lease() {
    use std::os::unix::fs::PermissionsExt;
    let (tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let tickets = |conn: &Connection| -> i64 { conn.query_row("SELECT COUNT(*) FROM resource_tickets", [], |r| r.get(0)).unwrap() };
    let before = tickets(&conn);
    let out = plan_path(&ws, "kakapo");
    let mut asked = |_: &[i64]| -> Result<InUseMap> { panic!("asked whether kakapo is in use") };
    run_preview(&ws, &mut conn, "kakapo", &["scraps".into()], 3, &eng, &actor(&ws), &out, Some(1), true, &mut asked).unwrap();
    assert!(out.exists() && tickets(&conn) == before, "a preview while busy: written, no ticket");
    assert!(engine_log(&ws).lines().all(|l| l.contains("--allow-busy")), "{}", engine_log(&ws));
    // Not while busy: a host in use is still refused, as before.
    assert!(run_preview(&ws, &mut conn, "kakapo", &["scraps".into()], 3, &eng, &actor(&ws), &out, Some(1), false, &mut |_: &[i64]| Ok(with_used(&ws, "kakapo", "exclusive_held"))).is_err());
    // The storage scan: measured over SSH although in use, with no reservation.
    let ssh = tmp.path().join("ssh");
    std::fs::write(&ssh, "#!/bin/sh\ncat <<'X'\n@@df\n 983000000000 212000000000\n@@du\n800\tbuilds/wip-a/\n@@mt\n1765400000\tbuilds/\n@@docker\n@@end\nX\n").unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let scan = ws.work_dir.join("data").join("host-storage").join("kakapo.json");
    scan_remote(&ws, "kakapo", &scan, &mut asked, &ssh.display().to_string(), true).unwrap();
    let v = read_json(&scan).unwrap();
    assert!(v["skip_reason"].is_null() && v["disk"]["total_bytes"].as_u64() == Some(983000000000), "{v}");
    assert_eq!(tickets(&conn), before);
}

#[test]
fn the_command_line_carries_the_busy_choice_to_the_run() {
    let (_tmp, ws, _conn) = scratch(true);
    let base = CliArgs { host: Some("kakapo".into()), kinds: vec!["scraps".into()], older_than_hours: Some(3), actor: Some("operator-ui".into()), ..Default::default() };
    let plan = CliArgs { plan: true, out: Some(plan_path(&ws, "kakapo")), allow_busy: true, ..base.clone() };
    assert!(matches!(cli_args(&ws, plan).unwrap(), CliRun::Preview { allow_busy: true, .. }));
    let plan = CliArgs { plan: true, out: Some(plan_path(&ws, "kakapo")), ..base.clone() };
    assert!(matches!(cli_args(&ws, plan).unwrap(), CliRun::Preview { allow_busy: false, .. }));
    let apply = CliArgs { apply: true, request: Some("clibusy00001".into()), job_id: Some("7".into()), allow_busy: true, ..base };
    assert!(matches!(cli_args(&ws, apply).unwrap(), CliRun::Apply(ApplyArgs { allow_busy: true, .. })));
}

#[test]
fn engine_errors_under_allow_busy_are_clean_and_its_lease_shape_is_accepted() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    // The report's host_lease under --allow-busy ({"skipped_allow_busy": true}) is fine.
    let a = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "wire00000001");
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "wire00000001")).unwrap()["result"]["status"], "ok");
    // An inherited CACHE_GC_REQUIRED_LOCKS never reaches the engine: it would refuse --allow-busy.
    std::env::set_var("CACHE_GC_REQUIRED_LOCKS", "kakapo");
    let b = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "wire00000002");
    run_apply(&ws, &mut conn, &b, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    std::env::remove_var("CACHE_GC_REQUIRED_LOCKS");
    assert_eq!(read_json(&summary_path(&ws, "kakapo", "wire00000002")).unwrap()["result"]["status"], "ok");
    // A config error (exit 2, a line on stderr, no report): an error that says why, nothing removed.
    std::fs::write(ws.repo_root.join("scripts").join("cfgerr-kakapo-scraps-plan"), "").unwrap();
    let c = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "wire00000003");
    run_apply(&ws, &mut conn, &c, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "wire00000003")).unwrap()["result"].clone();
    assert!(r["status"] == "error" && r.to_string().contains("allow_busy does not match") && r["removed_total"].as_u64().unwrap_or(0) == 0, "{r}");
    // The same at the removal: no report, so what it removed is unknown (it may have stopped part way).
    std::fs::remove_file(ws.repo_root.join("scripts").join("cfgerr-kakapo-scraps-plan")).unwrap();
    std::fs::write(ws.repo_root.join("scripts").join("cfgerr-kakapo-scraps-apply"), "").unwrap();
    let d = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "wire00000004");
    run_apply(&ws, &mut conn, &d, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, "kakapo", "wire00000004")).unwrap()["result"].clone();
    assert!(r["status"] == "unknown" && r.to_string().contains("allow_busy does not match"), "{r}");
}

#[test]
fn the_api_cleanup_status_says_in_progress_age_timeframe_and_skip_reason() {
    let (_tmp, ws, conn) = scratch(true);
    let args = launched(&ws, &conn, &["dodo"], &["scraps", "build_caches"], "api000000001", false);
    write_json(&progress_path(&ws, "dodo", "api000000001"), &json!({ "host": "dodo", "request_id": "api000000001", "job_id": args.job_id, "step_started": now_iso(), "steps": [] })).unwrap();
    write_json(&classes_path(&ws, "dodo"), &json!({ "applicable_classes": ["scraps", "build-caches"], "present_build_caches": ["kache/aarch64-unknown-linux-gnu", "sccache-very-long-name", "jit-cache-store", "cargo-home", "export-cache"] })).unwrap();
    let mut map = with_used(&ws, "kakapo", "exclusive_held");
    map.get_mut("kakapo").unwrap().holder = Some("h".repeat(300));
    let map = Ok(map);
    // A running cleanup: in progress, its job, age and timeframe; nothing is cut (no byte cap here).
    let v = cleanup_status(&ws, &conn, "dodo", &map);
    assert_eq!((v["state"].as_str(), v["cleanup_in_progress"].as_bool(), v["job_id"].as_i64(), v["older_than_hours"].as_u64()), (Some("running"), Some(true), Some(args.job_id), Some(3)), "{v}");
    assert!(v["age_s"].as_i64().is_some_and(|a| a >= 0), "{v}");
    assert!(v["started_at"].is_string() && v["stores"].as_array().is_some_and(|s| s.len() == 5), "{v}");
    // An idle host in use: not in progress, no age; why Clean up all hosts with skip_busy would skip it, uncut.
    let k = cleanup_status(&ws, &conn, "kakapo", &map);
    assert_eq!((k["cleanup_in_progress"].as_bool(), k["age_s"].is_null(), k["in_use"].as_bool(), k["in_use_reason"].as_str()), (Some(false), true, Some(true), Some("exclusive_held")), "{k}");
    assert_eq!(k["in_use_holder"].as_str().unwrap().chars().count(), 80);
    // The snapshot entry is unchanged by this: no new keys, still at most HOST_SECTION_MAX bytes.
    let s = snapshot_section(&ws, &conn, map.clone());
    assert!(s.as_object().unwrap().values().all(|e| e.get("cleanup_in_progress").is_none() && e.get("age_s").is_none()));
    assert!(serde_json::to_vec(&s["dodo"]).unwrap().len() <= HOST_SECTION_MAX);
    // Records that cannot be read: whether a cleanup runs is not known (null), and the host is in use.
    std::fs::write(meta_path(&ws, "maxq", "api000000002"), "{ not json").unwrap();
    let m = cleanup_status(&ws, &conn, "maxq", &map);
    assert_eq!((m["cleanup_in_progress"].is_null(), m["in_use"].as_bool(), m["in_use_reason"].as_str()), (true, Some(true), Some("state_unknown")), "{m}");
    // The in-use source could not be read: in use, never free.
    let e = cleanup_status(&ws, &conn, "emu", &Err("db locked".into()));
    assert_eq!((e["in_use"].as_bool(), e["in_use_reason"].as_str(), e["cleanup_in_progress"].as_bool()), (Some(true), Some("in_use_unknown"), Some(false)));
}

#[test]
fn the_hosts_api_body_adds_cleanup_to_configured_hosts_and_lists_every_host() {
    let (_tmp, ws, conn) = scratch(true);
    let local = local_host(&ws);
    let telemetry = vec![json!({ "host": "dodo", "cpu_pct": 3.0, "telemetry_status": "ok" }), json!({ "host": "elsewhere", "cpu_pct": 1.0 }), json!({ "host": local, "cpu_pct": 9.0 })];
    let body = hosts_api_body(&ws, &conn, telemetry, "2026-12-13T00:00:00Z".into());
    let hosts = body["hosts"].as_array().unwrap();
    assert_eq!(hosts.len(), 3, "every telemetry entry, in order");
    assert_eq!((hosts[0]["telemetry_status"].as_str(), hosts[0]["cleanup"]["supported"].as_bool()), (Some("ok"), Some(true)), "telemetry fields kept: {}", hosts[0]);
    assert!(hosts[0]["cleanup"]["cleanup_in_progress"].is_boolean());
    assert!(hosts[1].get("cleanup").is_none(), "not a configured host: no cleanup");
    assert!(hosts[2]["cleanup"].is_object(), "this host by its own name");
    let all = body["host_cleanup"].as_object().unwrap();
    assert_eq!(all.len(), fleet_hosts(&ws).len(), "every configured host, with or without telemetry");
    assert!(all.values().all(|v| v.get("cleanup_in_progress").is_some()));
    assert_eq!(body["generated_at"], "2026-12-13T00:00:00Z");
}

#[test]
fn one_hosts_request_lists_the_cleanup_records_once() {
    let (_tmp, ws, conn) = scratch(true);
    // Records for several hosts, a group run among them, and an unreadable meta on one host.
    launched(&ws, &conn, &["dodo"], &["scraps"], "once00000001", false);
    launched(&ws, &conn, &["ostrich", "emu"], &["scraps"], "once00000002", true);
    launched(&ws, &conn, &["kakapo"], &["scraps"], "once00000003", false);
    std::fs::write(meta_path(&ws, "maxq", "once00000004"), "{ not json").unwrap();
    let hosts = fleet_hosts(&ws).len();
    assert_eq!(hosts, 6, "this host and five others");
    let listings = || RECORD_LISTINGS.with(|c| c.get());
    let before = listings();
    let body = hosts_api_body(&ws, &conn, Vec::<Value>::new(), "t".into());
    assert_eq!(listings() - before, 1, "one /api/hosts body lists the records folder once, not once per host");
    let all = body["host_cleanup"].as_object().unwrap();
    assert_eq!(all.len(), hosts);
    // The shared listing keeps each host's own answer: running hosts, the group members, and a
    // host with an unreadable meta fails closed on its own without touching the others.
    for h in ["dodo", "ostrich", "emu", "kakapo"] {
        assert!(matches!(all[h]["state"].as_str(), Some("queued" | "running")) && all[h]["cleanup_in_progress"] == true, "{h}: {}", all[h]);
    }
    assert_eq!((all["maxq"]["cleanup_in_progress"].is_null(), all["maxq"]["in_use_reason"].as_str()), (true, Some("state_unknown")));
    let me = local_host(&ws);
    assert_eq!((all[&me]["state"].as_str(), all[&me]["cleanup_in_progress"].as_bool()), (Some("idle"), Some(false)), "{}", all[&me]);
    // Each host alone gives the same answer as the shared listing.
    let map = live_in_use(&ws, &[]).map_err(|e| format!("{e:#}"));
    for h in fleet_hosts(&ws) {
        let mut one = cleanup_status(&ws, &conn, &h, &map);
        let mut shared = all[&h].clone();
        one["age_s"] = Value::Null;
        shared["age_s"] = Value::Null;
        assert_eq!(one, shared, "{h}");
    }
    // The snapshot section also lists once.
    let before = listings();
    let _ = snapshot_section(&ws, &conn, Ok(free_map(&ws)));
    assert_eq!(listings() - before, 1, "the snapshot section lists the records folder once");
}

#[test]
fn g4_docker_scope_plans_applies_between_scraps_and_build_caches() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    let all_kinds: Vec<String> = ["kache", "build_caches", "docker", "tmp", "scraps", "builds"]
        .iter().map(|s| s.to_string()).collect();
    let ordered = steps(true, &all_kinds);
    assert_eq!(
        ordered.iter().map(|s| s.key).collect::<Vec<_>>(),
        ["engine_scraps", "native_scraps", "engine_docker", "engine_build_caches", "native_kache"]
    );
    assert_eq!(host_max_run(&ordered), 3 * ENGINE_STEP_SECS + 2 * NATIVE_STEP_SECS + RUN_SLACK_SECS);
    assert!(wants_cli(&ws, None, &["docker".into()], false));

    // Preview + apply `docker` scope on a remote host via the engine (`--class docker`).
    let out = plan_path(&ws, "kakapo");
    run_preview(&ws, &mut conn, "kakapo", &["docker".into()], 48, &eng, &actor(&ws), &out, Some(1), true, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert!(out.exists());
    let log_plan = engine_log(&ws);
    assert!(log_plan.contains("--class docker") && log_plan.contains("--plan"), "{log_plan}");

    let a = launched_busy(&ws, &conn, &["kakapo"], &["scraps", "docker"], "g4docker0001");
    run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let res = read_json(&summary_path(&ws, "kakapo", "g4docker0001")).unwrap()["result"].clone();
    assert_eq!(res["status"], "ok", "{res}");
    let step_keys: Vec<&str> = res["steps"].as_array().unwrap().iter().filter_map(|s| s["key"].as_str()).collect();
    assert_eq!(step_keys, ["engine_scraps", "engine_docker"]);

    // `post_batch` accepts `docker` scope without requiring `confirm: "build_caches"`.
    let mut calls = Calls::new();
    let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
        calls.push((name.into(), cmd, max));
        Ok(calls.len() as i64 + 700)
    };
    let body = json!({ "scopes": ["scraps", "docker"], "older_than_hours": 3, "request_id": "g4batch00001" });
    let (st, v) = post_batch(&ws, &conn, &body, None, &mut launch, &mut |_: &[i64]| Ok(free_map(&ws)));
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["scopes"], json!(["scraps", "docker"]));
    assert!(calls.iter().any(|(_, cmd, _)| cmd.iter().any(|a| a.contains("docker"))), "{calls:?}");
}

#[test]
fn g7_batch_skip_busy_cleans_untargeted_sparks_under_narrowed_serving_lock() {
    let (_tmp, ws, mut conn) = scratch_hosts(true, &CLUSTER_HOSTS, CLUSTER_LOCKS);
    std::fs::write(ws.repo_root.join("run.sh"), "#!/bin/sh\n").unwrap();
    let run_sh = ws.repo_root.join("run.sh");
    let eng = engine(&ws);
    let (mut other, pid, ticks) = other_process();

    // Real 2-Spark non-exclusive serving lock held by another process targeting ostrich + dodo.
    let serving_cmd = format!("SPARK_HOSTS=ostrich,dodo {}", run_sh.display());
    let serving = crate::resource::acquire_ticket(
        &ws,
        &mut conn,
        &["sparks".into()],
        false,
        false,
        0,
        Some(600),
        false,
        30,
        "claude",
        &serving_cmd,
    )
    .unwrap()
    .unwrap();
    hand_to(&conn, serving.ticket_seq, pid, ticks);

    let mut calls = Calls::new();
    let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
        calls.push((name.into(), cmd, max));
        Ok(add_job(&conn, name, "running"))
    };
    let body = json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "g7spark00001", "skip_busy": true });
    let (st, v) = post_batch(&ws, &conn, &body, Some(SESSION), &mut launch, &mut |ignore: &[i64]| live_in_use(&ws, ignore));
    assert_eq!(st, 200, "{v}");
    let row = |h: &str| v["hosts"].as_array().unwrap().iter().find(|r| r["host"] == h).unwrap().clone();
    assert_eq!(row("ostrich")["state"], "skipped");
    assert_eq!(row("ostrich")["reason"], "serving_lock_held");
    assert_eq!(row("dodo")["state"], "skipped");
    for idle in ["emu", "kiwi", "rhea", "moa"] {
        assert_eq!(row(idle)["state"], "queued", "{idle} should be queued");
    }

    // NEVER pass `--allow-busy` when `skip_busy: true` — not on the sparks group, not on any host!
    let sparks_call = calls.iter().find(|(n, _, _)| n == "host-gc-apply-group-sparks-g7spark00001").expect("sparks group launched");
    assert!(sparks_call.1.contains(&"emu,kiwi,rhea,moa".to_string()), "{:?}", sparks_call.1);
    assert!(!sparks_call.1.contains(&"--allow-busy".to_string()), "must never pass --allow-busy when skip_busy=true: {:?}", sparks_call.1);
    for idle in ["emu", "kiwi", "rhea", "moa"] {
        assert!(!read_meta(&ws, idle, "g7spark00001").unwrap().unwrap().allow_busy, "{idle} meta must keep allow_busy=false");
    }
    let kakapo_call = calls.iter().find(|(n, _, _)| n == "host-gc-apply-kakapo-g7spark00001").expect("kakapo launched");
    assert!(!kakapo_call.1.contains(&"--allow-busy".to_string()), "{:?}", kakapo_call.1);
    assert!(!read_meta(&ws, "kakapo", "g7spark00001").unwrap().unwrap().allow_busy);

    // Executing `run_apply` with `allow_busy = false` cleans BOTH `emu` (sparks-only lock) and
    // `rhea` (sparks + per-host `rhea` lock) while the narrowed 2-Spark serving lock is STILL held,
    // without passing `--allow-busy` to the engine.
    let job_id = row("emu")["job_id"].as_i64().unwrap();
    let me = std::process::id() as i64;
    let my_ticks = crate::proc_util::read_proc_stat(me).unwrap().start_ticks;
    conn.execute("UPDATE jobs SET pid = ?1, pid_start_ticks = ?2 WHERE id = ?3", params![me, my_ticks, job_id]).unwrap();
    let unit: String = conn.query_row("SELECT unit_name FROM jobs WHERE id = ?1", params![job_id], |r| r.get(0)).unwrap();
    let args = ApplyArgs {
        hosts: vec!["emu".into(), "kiwi".into(), "rhea".into(), "moa".into()],
        kinds: vec!["scraps".into()],
        older_than_hours: 3,
        request_id: "g7spark00001".into(),
        actor: actor(&ws),
        job_id,
        unit: Some(unit),
        allow_busy: false,
    };
    run_apply(&ws, &mut conn, &args, &eng, &mut |ignore: &[i64]| live_in_use(&ws, ignore)).unwrap();
    for idle in ["emu", "kiwi", "rhea", "moa"] {
        let res = read_json(&summary_path(&ws, idle, "g7spark00001")).unwrap()["result"].clone();
        assert_eq!(res["status"], "ok", "{idle}: {res}");
    }
    let log = engine_log(&ws);
    assert!(!log.contains("--allow-busy"), "engine must never be given --allow-busy when skip_busy=true: {log}");
    for idle in ["emu", "kiwi", "rhea", "moa"] {
        assert!(log.contains(&format!("--hosts {idle} --class scraps")), "{idle} not cleaned: {log}");
    }
    assert_eq!(held_tickets(&conn), 1, "only the 2-Spark serving ticket remains held");

    crate::resource::release_ticket(&mut conn, serving.ticket_seq).unwrap();
    let _ = other.kill();
    let _ = other.wait();
}

#[test]
fn g7_skip_busy_narrowed_group_refuses_host_that_becomes_busy_before_apply() {
    let (_tmp, ws, mut conn) = scratch_hosts(true, &CLUSTER_HOSTS, CLUSTER_LOCKS);
    std::fs::write(ws.repo_root.join("run.sh"), "#!/bin/sh\n").unwrap();
    let run_sh = ws.repo_root.join("run.sh");
    let eng = engine(&ws);
    let (mut other, pid, ticks) = other_process();

    // Active 2-Spark non-exclusive serving lock on ostrich + dodo.
    let serving_cmd = format!("SPARK_HOSTS=ostrich,dodo {}", run_sh.display());
    let serving = crate::resource::acquire_ticket(
        &ws,
        &mut conn,
        &["sparks".into()],
        false,
        false,
        0,
        Some(600),
        false,
        30,
        "claude",
        &serving_cmd,
    )
    .unwrap()
    .unwrap();
    hand_to(&conn, serving.ticket_seq, pid, ticks);

    let insert_queued = |conn: &Connection, resources: &[&str], exclusive: bool, cmd: &str| -> i64 {
        conn.execute(
            "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
             VALUES (?1, ?2, 0, 'queued', ?3, ?4, 'codex', ?5, '2026-12-20T05:00:00Z')",
            params![serde_json::to_string(resources).unwrap(), exclusive as i64, pid, ticks, cmd],
        )
        .unwrap();
        conn.last_insert_rowid()
    };
    let clear_log = |ws: &Workspace| {
        let _ = std::fs::remove_file(ws.repo_root.join("scripts").join("calls.log"));
    };

    // 1. Queued opaque `sparks` lock arrives while GC waits -> `emu` MUST be skipped!
    let q_opaque = insert_queued(&conn, &["sparks"], false, "./scripts/bench/run-6spark.sh");
    clear_log(&ws);
    let a1 = launched(&ws, &conn, &["emu"], &["scraps"], "g7race000001", true);
    run_apply(&ws, &mut conn, &a1, &eng, &mut |ignore: &[i64]| live_in_use(&ws, ignore)).unwrap();
    let r1 = read_json(&summary_path(&ws, "emu", "g7race000001")).unwrap()["result"].clone();
    assert_eq!((r1["status"].as_str(), r1["skip_reason"].as_str()), (Some("skipped"), Some("serving_lock_queued")), "{r1}");
    assert!(engine_log(&ws).is_empty(), "queued opaque sparks lock must block before engine runs");
    conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![q_opaque]).unwrap();

    // 2. Queued narrowed `sparks` lock covering `emu` arrives -> `emu` MUST be skipped!
    let q_emu_cmd = format!("SPARK_HOSTS=emu {}", run_sh.display());
    let q_emu = insert_queued(&conn, &["sparks"], false, &q_emu_cmd);
    clear_log(&ws);
    let a2 = launched(&ws, &conn, &["emu"], &["scraps"], "g7race000002", true);
    run_apply(&ws, &mut conn, &a2, &eng, &mut |ignore: &[i64]| live_in_use(&ws, ignore)).unwrap();
    let r2 = read_json(&summary_path(&ws, "emu", "g7race000002")).unwrap()["result"].clone();
    assert_eq!((r2["status"].as_str(), r2["skip_reason"].as_str()), (Some("skipped"), Some("serving_lock_queued")), "{r2}");
    assert!(engine_log(&ws).is_empty());
    conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![q_emu]).unwrap();

    // 3. Queued `--exclusive` `sparks` lock (even naming only ostrich,dodo) -> `emu` MUST be skipped!
    let q_excl = insert_queued(&conn, &["sparks"], true, "SPARK_HOSTS=ostrich,dodo ./run.sh");
    clear_log(&ws);
    let a3 = launched(&ws, &conn, &["emu"], &["scraps"], "g7race000003", true);
    run_apply(&ws, &mut conn, &a3, &eng, &mut |ignore: &[i64]| live_in_use(&ws, ignore)).unwrap();
    let r3 = read_json(&summary_path(&ws, "emu", "g7race000003")).unwrap()["result"].clone();
    assert_eq!((r3["status"].as_str(), r3["skip_reason"].as_str()), (Some("skipped"), Some("exclusive_queued")), "{r3}");
    assert!(engine_log(&ws).is_empty());
    conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![q_excl]).unwrap();

    // 4. Host-specific lock on `rhea` acquired while GC waits -> `rhea` skipped, `emu` still cleans!
    let rhea_lock = crate::resource::acquire_ticket(
        &ws,
        &mut conn,
        &["rhea".into()],
        false,
        false,
        0,
        Some(600),
        false,
        30,
        "codex",
        "rhea-build",
    )
    .unwrap()
    .unwrap();
    hand_to(&conn, rhea_lock.ticket_seq, pid, ticks);
    clear_log(&ws);
    let a4 = launched(&ws, &conn, &["emu", "rhea"], &["scraps"], "g7race000004", true);
    run_apply(&ws, &mut conn, &a4, &eng, &mut |ignore: &[i64]| live_in_use(&ws, ignore)).unwrap();
    assert_eq!(read_json(&summary_path(&ws, "emu", "g7race000004")).unwrap()["result"]["status"], "ok");
    let r4_rhea = read_json(&summary_path(&ws, "rhea", "g7race000004")).unwrap()["result"].clone();
    assert_eq!((r4_rhea["status"].as_str(), r4_rhea["skip_reason"].as_str()), (Some("skipped"), Some("serving_lock_held")), "{r4_rhea}");
    assert!(!engine_log(&ws).contains("--hosts rhea"), "{}", engine_log(&ws));
    crate::resource::release_ticket(&mut conn, rhea_lock.ticket_seq).unwrap();

    // 5. Even if outer `in_use` view is stale (`free_map`), a live queued opaque `sparks` lock in
    // SQLite causes `reserve_for_apply` to fail closed with `lease_busy` and zero engine contact!
    let q_stale = insert_queued(&conn, &["sparks"], false, "./scripts/bench/run-all.sh");
    clear_log(&ws);
    let a5 = launched(&ws, &conn, &["emu"], &["scraps"], "g7race000005", true);
    run_apply(&ws, &mut conn, &a5, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    let r5 = read_json(&summary_path(&ws, "emu", "g7race000005")).unwrap()["result"].clone();
    assert_eq!((r5["status"].as_str(), r5["skip_reason"].as_str()), (Some("skipped"), Some("lease_busy")), "{r5}");
    assert!(engine_log(&ws).is_empty());
    conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![q_stale]).unwrap();

    // 6. Mid-group race: `emu` cleans OK, then a lock covering `kiwi` appears before `kiwi` starts ->
    // `kiwi` is skipped instead of cleaned concurrently!
    clear_log(&ws);
    let a6 = launched(&ws, &conn, &["emu", "kiwi"], &["scraps"], "g7race000006", true);
    let mut call_n = 0usize;
    let mut q_kiwi_mid: Option<i64> = None;
    run_apply(&ws, &mut conn, &a6, &eng, &mut |ignore: &[i64]| {
        call_n += 1;
        // emu calls `in_use` at reserve (1, 2) and pre-apply (3); before kiwi's reserve (4),
        // simulate a new serving ticket covering kiwi arriving.
        if call_n == 4 && q_kiwi_mid.is_none() {
            let db = crate::db::open_workspace_db(&ws)?;
            let q_kiwi_cmd = format!("SPARK_HOSTS=kiwi {}", run_sh.display());
            db.execute(
                "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
                 VALUES ('[\"sparks\"]', 0, 0, 'queued', ?1, ?2, 'codex', ?3, '2026-12-20T05:00:00Z')",
                params![pid, ticks, q_kiwi_cmd],
            )?;
            q_kiwi_mid = Some(db.last_insert_rowid());
        }
        live_in_use(&ws, ignore)
    })
    .unwrap();
    assert_eq!(read_json(&summary_path(&ws, "emu", "g7race000006")).unwrap()["result"]["status"], "ok");
    let r6_kiwi = read_json(&summary_path(&ws, "kiwi", "g7race000006")).unwrap()["result"].clone();
    assert_eq!((r6_kiwi["status"].as_str(), r6_kiwi["skip_reason"].as_str()), (Some("skipped"), Some("serving_lock_queued")), "{r6_kiwi}");
    assert!(!engine_log(&ws).contains("--hosts kiwi"), "kiwi must not be contacted after becoming busy: {}", engine_log(&ws));
    if let Some(seq) = q_kiwi_mid {
        conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![seq]).unwrap();
    }

    // 7. Race between `--plan` and `--apply` while `sparks` is bypassed -> `pre_apply_check` skips `--apply`!
    clear_log(&ws);
    let a7 = launched(&ws, &conn, &["emu"], &["scraps"], "g7race000007", true);
    let mut pre_n = 0usize;
    let mut q_between: Option<i64> = None;
    run_apply(&ws, &mut conn, &a7, &eng, &mut |ignore: &[i64]| {
        pre_n += 1;
        // Calls 1 & 2 are during `reserve_for_apply`; call 3 is `pre_apply_check` right after `--plan`.
        if pre_n == 3 && q_between.is_none() {
            let db = crate::db::open_workspace_db(&ws)?;
            db.execute(
                "INSERT INTO resource_tickets (resources_json, exclusive, is_gate, state, pid, pid_start_ticks, owner, command, created_at)
                 VALUES ('[\"sparks\"]', 0, 0, 'queued', ?1, ?2, 'codex', './scripts/bench/run-all.sh', '2026-12-20T05:00:00Z')",
                params![pid, ticks],
            )?;
            q_between = Some(db.last_insert_rowid());
        }
        live_in_use(&ws, ignore)
    })
    .unwrap();
    let r7 = read_json(&summary_path(&ws, "emu", "g7race000007")).unwrap()["result"].clone();
    assert_eq!((r7["status"].as_str(), r7["skip_reason"].as_str()), (Some("skipped"), Some("serving_lock_queued")), "{r7}");
    let log7 = engine_log(&ws);
    assert!(log7.contains("--plan") && !log7.contains("--apply"), "must skip --apply after host became busy during --plan: {log7}");
    if let Some(seq) = q_between {
        conn.execute("DELETE FROM resource_tickets WHERE seq = ?1", params![seq]).unwrap();
    }

    // 8. `build_caches` / `docker` MUST NOT bypass `sparks` even under a narrowed serving lock!
    for (kind, rid) in [("build_caches", "g7race000008"), ("docker", "g7race000009")] {
        clear_log(&ws);
        let a = launched(&ws, &conn, &["emu"], &[kind], rid, true);
        run_apply(&ws, &mut conn, &a, &eng, &mut |ignore: &[i64]| live_in_use(&ws, ignore)).unwrap();
        let r = read_json(&summary_path(&ws, "emu", rid)).unwrap()["result"].clone();
        assert_eq!((r["status"].as_str(), r["skip_reason"].as_str()), (Some("skipped"), Some("lease_busy")), "{kind}: {r}");
        assert!(engine_log(&ws).is_empty(), "{kind} must not run without full sparks reservation");
    }

    crate::resource::release_ticket(&mut conn, serving.ticket_seq).unwrap();
    assert_eq!(held_tickets(&conn), 0);
    let _ = other.kill();
    let _ = other.wait();
}

struct PlanTimeoutGuard;
impl PlanTimeoutGuard {
    fn set(d: Duration) -> Self {
        TEST_PLAN_OUTER_TIMEOUT.with(|c| c.set(Some(d)));
        Self
    }
}
impl Drop for PlanTimeoutGuard {
    fn drop(&mut self) {
        TEST_PLAN_OUTER_TIMEOUT.with(|c| c.set(None));
    }
}

#[test]
fn preview_timeout_writes_summary_runs_independent_phases_and_exits_nonzero() {
    use std::fs::File;
    let (_tmp, ws, mut conn) = scratch(true);
    let local = local_host(&ws);
    let eng = engine(&ws);
    // Create an old local scratch dir so `native_scraps` has real work to reclaim even when
    // `engine_scraps` times out during preview.
    let old = std::time::SystemTime::now() - Duration::from_secs(10 * 3600);
    let scratch_dir = ws.work_dir.join("scratch").join("old-timeout-1491");
    std::fs::create_dir_all(&scratch_dir).unwrap();
    std::fs::write(scratch_dir.join("payload.bin"), b"0123456789").unwrap();
    File::options().write(true).open(scratch_dir.join("payload.bin")).unwrap().set_modified(old).unwrap();
    File::open(&scratch_dir).unwrap().set_modified(old).unwrap();

    // Force `engine_scraps` preview to exceed the outer plan watchdog while `engine_build_caches`
    // completes immediately.
    std::fs::write(ws.repo_root.join("scripts").join(format!("sleep-{local}-scraps-plan")), "5").unwrap();
    let _guard = PlanTimeoutGuard::set(Duration::from_millis(250));

    let a = launched_busy(&ws, &conn, &[local.as_str()], &["scraps", "tmp", "build_caches", "kache"], "tmout0000001");
    let code = run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| -> Result<InUseMap> { panic!("allow_busy") }).unwrap();
    assert_eq!(code, 1, "preview timeout must NEVER silently return Ok(0)");

    // Summary JSON must be written before returning non-zero.
    let summary = read_json(&summary_path(&ws, &local, "tmout0000001")).expect("summary written on error");
    let r = &summary["result"];
    assert_eq!(r["status"], "partial_error", "{r}");
    assert!(r["freed_bytes"].as_u64().unwrap_or(0) > 0, "independent phases must reclaim bytes: {r}");
    assert!(!scratch_dir.exists(), "native_scraps must still run and remove old scratch");

    let step_statuses: Vec<(&str, &str)> = r["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s["key"].as_str().unwrap(), s["status"].as_str().unwrap()))
        .collect();
    assert_eq!(
        step_statuses,
        vec![
            ("engine_scraps", "error"),
            ("native_scraps", "ok"),
            ("engine_build_caches", "ok"),
            ("native_kache", "ok"),
        ],
        "{r}"
    );
    let warn_text = serde_json::to_string(&r["warnings"]).unwrap();
    assert!(warn_text.contains("later independent steps still ran"), "{warn_text}");
    assert!(warn_text.contains("preview timed out"), "{warn_text}");
    assert!(!warn_text.contains("what it removed is unknown"), "read-only preview timeout must not say deletions unknown: {warn_text}");

    // Even when the job row is recorded as failed (exit=1), `get_apply` still reads the written summary.
    conn.execute("UPDATE jobs SET status = 'failed', exit_code = 1 WHERE id = ?1", params![a.job_id]).unwrap();
    let view_reply = get_apply(&ws, &conn, &local).1;
    assert_eq!(view_reply["state"], "ready", "{view_reply}");
    assert_eq!(view_reply["result"]["status"], "partial_error", "{view_reply}");
}

#[test]
fn error_with_zero_freed_bytes_writes_summary_and_exits_nonzero_never_ok_zero() {
    // Regression for Job #39163: engine_scraps preview fails/times out and subsequent independent
    // phases have nothing to delete (freed_bytes == 0) -> summary has status=="error" AND exit==1.
    let (_tmp, ws, mut conn) = scratch(true);
    let local = local_host(&ws);
    let eng = engine(&ws);
    std::fs::write(ws.repo_root.join("scripts").join(format!("sleep-{local}-scraps-plan")), "5").unwrap();
    std::fs::write(ws.repo_root.join("scripts").join(format!("empty-{local}-build-caches-plan")), "").unwrap();
    std::fs::write(ws.repo_root.join("scripts").join(format!("empty-{local}-build-caches-apply")), "").unwrap();
    let _guard = PlanTimeoutGuard::set(Duration::from_millis(250));

    let a = launched_busy(&ws, &conn, &[local.as_str()], &["scraps", "tmp", "build_caches", "kache"], "j39163000001");
    let code = run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| -> Result<InUseMap> { panic!("allow_busy") }).unwrap();
    assert_eq!(code, 1, "status=='error' with freed_bytes==0 must exit non-zero, NEVER Ok(0)");

    let summary = read_json(&summary_path(&ws, &local, "j39163000001")).expect("summary written");
    let r = &summary["result"];
    assert_eq!((r["status"].as_str(), r["freed_bytes"].as_u64()), (Some("error"), Some(0)), "{r}");
    let step_statuses: Vec<(&str, &str)> = r["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s["key"].as_str().unwrap(), s["status"].as_str().unwrap()))
        .collect();
    assert_eq!(
        step_statuses,
        vec![
            ("engine_scraps", "error"),
            ("native_scraps", "ok"),
            ("engine_build_caches", "ok"),
            ("native_kache", "ok"),
        ],
        "independent steps still ran instead of remaining not_run: {r}"
    );
    conn.execute("UPDATE jobs SET status = 'failed', exit_code = 1 WHERE id = ?1", params![a.job_id]).unwrap();
    assert_eq!(get_apply(&ws, &conn, &local).1["state"], "failed");
}

#[test]
fn error_then_unknown_escalates_to_unknown_and_exits_nonzero() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    set_status(&ws, "kakapo", "scraps", "plan", "error", None);
    set_status(&ws, "kakapo", "build-caches", "apply", "apply_timeout_deletions_unknown", None);
    let a = launched(&ws, &conn, &["kakapo"], &["scraps", "build_caches"], "escal0000001", false);
    let code = run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| Ok(free_map(&ws))).unwrap();
    assert_eq!(code, 1);
    let r = read_json(&summary_path(&ws, "kakapo", "escal0000001")).unwrap()["result"].clone();
    assert_eq!(r["status"], "unknown", "later unknown must never be masked by earlier error: {r}");
    assert_eq!((r["steps"][0]["status"].as_str(), r["steps"][1]["status"].as_str()), (Some("error"), Some("unknown")));
}

#[test]
fn run_preview_continues_independent_phases_on_timeout_and_exits_nonzero() {
    use std::fs::File;
    let (_tmp, ws, mut conn) = scratch(true);
    let local = local_host(&ws);
    let eng = engine(&ws);
    let old = std::time::SystemTime::now() - Duration::from_secs(10 * 3600);
    let scratch_dir = ws.work_dir.join("scratch").join("old-preview-1491");
    std::fs::create_dir_all(&scratch_dir).unwrap();
    std::fs::write(scratch_dir.join("f"), b"hello").unwrap();
    File::options().write(true).open(scratch_dir.join("f")).unwrap().set_modified(old).unwrap();
    File::open(&scratch_dir).unwrap().set_modified(old).unwrap();

    std::fs::write(ws.repo_root.join("scripts").join(format!("sleep-{local}-scraps-plan")), "5").unwrap();
    let _guard = PlanTimeoutGuard::set(Duration::from_millis(250));

    // Multi-step preview: engine_scraps times out, native_scraps succeeds -> writes partial preview
    // JSON with warnings AND exits non-zero (Ok(1)).
    let out = plan_path(&ws, &local);
    let code = run_preview(
        &ws,
        &mut conn,
        &local,
        &["scraps".into(), "tmp".into()],
        3,
        &eng,
        &actor(&ws),
        &out,
        Some(1),
        true,
        &mut |_: &[i64]| Ok(free_map(&ws)),
    )
    .unwrap();
    assert_eq!(code, 1, "partial preview with timed-out phase must exit non-zero");
    let p = read_json(&out).expect("partial preview JSON written");
    assert_eq!(p["reclaimable_paths"].as_u64(), Some(1), "{p}");
    let warn_text = serde_json::to_string(&p["warnings"]).unwrap();
    assert!(warn_text.contains("engine_scraps: error") && warn_text.contains("timed out"), "{warn_text}");

    // Single-step preview where the only phase times out -> no file left behind and returns Err.
    let err = run_preview(
        &ws,
        &mut conn,
        &local,
        &["scraps".into()],
        3,
        &eng,
        &actor(&ws),
        &out,
        Some(1),
        true,
        &mut |_: &[i64]| Ok(free_map(&ws)),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert!(!out.exists(), "failed preview must not leave a stale preview file");
}

#[test]
fn engine_timeout_budget_defaults_and_config_overrides() {
    let (_tmp, mut ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    // Defaults raised from 300s/1500s to 900s/1800s with 120s outer grace.
    assert_eq!(ENGINE_PLAN_SECS, 900);
    assert_eq!(ENGINE_APPLY_SECS, 1800);
    assert_eq!(ENGINE_PLAN_GRACE_SECS, 120);
    assert_eq!(ENGINE_APPLY_GRACE_SECS, 120);
    assert_eq!(ENGINE_STEP_SECS, 2940);
    assert_eq!(engine_plan_secs(&ws), 900);
    assert_eq!(engine_apply_secs(&ws), 1800);
    assert_eq!(engine_step_secs(&ws), 2940);

    // Clamping of config overrides: below min -> min (60), above max -> max (7200 / 14400).
    ws.config.gc.engine_plan_secs = Some(5);
    ws.config.gc.engine_apply_secs = Some(10);
    assert_eq!((engine_plan_secs(&ws), engine_apply_secs(&ws)), (60, 60));
    ws.config.gc.engine_plan_secs = Some(99_999);
    ws.config.gc.engine_apply_secs = Some(99_999);
    assert_eq!((engine_plan_secs(&ws), engine_apply_secs(&ws)), (7200, 14400));

    // Custom valid overrides propagate to `--remote-timeout`, `--apply-timeout`, `post_run`, and `post_plan`.
    ws.config.gc.engine_plan_secs = Some(1200);
    ws.config.gc.engine_apply_secs = Some(2400);
    let one_engine = steps(false, &["scraps".into()]);
    assert_eq!(engine_step_secs(&ws), 1200 + 120 + 2400 + 120);
    assert_eq!(host_max_run_for(&ws, &one_engine), 1200 + 120 + 2400 + 120 + RUN_SLACK_SECS);
    assert_eq!(preview_max_run_for(&ws, &one_engine), 1200 + 120 + RUN_SLACK_SECS);

    let mut calls = Calls::new();
    let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
        calls.push((name.into(), cmd, max));
        Ok(add_job(&conn, name, "succeeded"))
    };
    let (s, _) = post_plan(&ws, "kakapo", &json!({ "kinds": ["scraps"] }), &mut launch, false);
    assert_eq!(s, 200);
    let (s, _) = post_run(&ws, &conn, "kakapo", &json!({ "kinds": ["scraps"], "request_id": "budget000001" }), None, &mut launch);
    assert_eq!(s, 200);
    drop(launch);
    assert_eq!(calls[0].2, 1200 + 120 + RUN_SLACK_SECS);
    assert_eq!(calls[1].2, 1200 + 120 + 2400 + 120 + RUN_SLACK_SECS);

    let a = launched_busy(&ws, &conn, &["kakapo"], &["scraps"], "budget000002");
    assert_eq!(run_apply(&ws, &mut conn, &a, &eng, &mut |_: &[i64]| -> Result<InUseMap> { panic!("allow_busy") }).unwrap(), 0);
    let log = engine_log(&ws);
    assert!(log.contains("--plan --remote-timeout 1200"), "{log}");
    assert!(log.contains("--remote-timeout 1200 --apply-timeout 2400"), "{log}");
}
