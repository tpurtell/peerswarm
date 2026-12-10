use super::*;

/// A fake engine (`[gc] fleet_command`): logs its argv, then writes a schema-1 report for `--hosts`
/// to `--plan-out`. A file `st-<host>-<class>-<plan|apply>` beside it sets that run's status
/// (`noreport`: write nothing), and `sr-...` its skip reason.
const FAKE_ENGINE: &str = r#"#!/bin/sh
D=$(dirname "$0")
printf '%s\n' "$*" >> "$D/calls.log"
H=; C=; M=; OUT=
while [ $# -gt 0 ]; do
  case "$1" in
    --hosts) H=$2; shift 2;;
    --class) C=$2; shift 2;;
    --plan) M=plan; shift;;
    --apply) M=apply; shift;;
    --plan-out) OUT=$2; shift 2;;
    *) shift;;
  esac
done
S=ok; [ -f "$D/st-$H-$C-$M" ] && S=$(cat "$D/st-$H-$C-$M")
R=; [ -f "$D/sr-$H-$C-$M" ] && R=$(cat "$D/sr-$H-$C-$M")
[ "$S" = noreport ] && exit 2
if [ "$M" = plan ]; then L=candidates; else L=removed; fi
printf '{"schema":1,"peerswarm_db":"/home/someone/x/peerswarm.db","hosts":[{"host":"%s","status":"%s","skip_reason":"%s","detail":"ticket #4 command=/home/someone/secret run","applicable_classes":["scraps","build-caches"],"present_build_caches":["kache/aarch64","sccache","jit"],"%s":[{"kind":"build_dir","cleanup_class":"%s","target":"/home/someone/Developer/x/peerswarm.state/caches/builds/wip-%s","rel":"builds/wip-%s","bytes":1000,"age_hours":5,"command":"rm -rf secret","meta":{"cwd":"/home/someone"}},{"kind":"wip_container","cleanup_class":"scraps","target":"wip-c1","bytes":0,"argv":["docker","rm"]}],"kept":[{"kind":"build_dir","reasons":["active job #7"],"reason_keys":["active_peerswarm_job"]},{"reason_keys":["Bad Key!"]}],"errors":[],"warnings":[],"totals":{"reclaimable_containers":1,"reclaimable_paths":1,"reclaimable_bytes":1000,"reclaimed_bytes_allocated":1000}}]}\n' "$H" "$S" "$R" "$L" "$C" "$H" "$H" > "$OUT"
[ "$S" = ok ] || exit 1
"#;

const SPARKS: [&str; 3] = ["ostrich", "dodo", "emu"];

fn scratch(fleet: bool) -> (tempfile::TempDir, Workspace, Connection) {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
    std::fs::create_dir_all(repo.join("scripts")).unwrap();
    let engine = repo.join("scripts").join("fake-gc");
    std::fs::write(&engine, FAKE_ENGINE).unwrap();
    std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
    let gc_cfg = if fleet { "\n[gc]\nfleet_command = \"scripts/fake-gc\"\n" } else { "" };
    let hosts: String = ["maxq", "kakapo", "ostrich", "dodo", "emu"].iter().map(|h| format!("\n[[remote_hosts]]\nhost = \"{h}\"\nrole = \"build\"\n")).collect();
    std::fs::write(
        repo.join("peerswarm.toml"),
        format!("[project]\nname = \"host585\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n{gc_cfg}{hosts}"),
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
    Engine { program: fleet_program(ws).ok(), peerswarm: None, probes: gc::Probes { systemctl: "true".into(), docker: "true".into(), gh: "true".into() } }
}

fn actor(ws: &Workspace) -> gc::Actor {
    gc::Actor::new(ws, "operator-ui", Some("ui-0123456789abcdef".into())).unwrap()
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

fn keys(v: &[Value]) -> Vec<String> {
    v.iter().map(|k| k["key"].as_str().unwrap().to_string()).collect()
}

#[test]
fn every_host_lists_its_kinds_and_build_caches_always_ask_first() {
    let (_tmp, ws, _conn) = scratch(true);
    let local = local_host(&ws);
    std::fs::create_dir_all(ws.caches_dir.join("sccache")).unwrap();
    let k = host_kinds(&ws, &local);
    assert_eq!(keys(&k.kinds), ["scraps", "builds", "worktrees", "task-caches", "tmp", "kache", "build_caches"]);
    for v in &k.kinds {
        assert_eq!(v["confirm"].as_bool(), Some(v["scope"] == "build_caches"), "{v}");
    }
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "kache").unwrap()["confirm"], true, "TJ #207: kache asks first");
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "build_caches").unwrap()["stores"], json!(["sccache"]));
    assert_eq!(k.kinds.iter().find(|v| v["key"] == "scraps").unwrap()["label"], "Containers and build leftovers");
    // A host not looked at yet lists both remote kinds and names no stores.
    let m = host_kinds(&ws, "maxq");
    assert_eq!((keys(&m.kinds), m.probed, m.kinds[1]["stores"].clone()), (vec!["scraps".to_string(), "build_caches".into()], false, Value::Null));
    // After a report, its own classes and stores.
    write_json(&classes_path(&ws, "kakapo"), &json!({ "applicable_classes": ["scraps"], "present_build_caches": [] })).unwrap();
    let kk = host_kinds(&ws, "kakapo");
    assert_eq!((keys(&kk.kinds), kk.probed, kk.scopes()), (vec!["scraps".to_string()], true, vec!["scraps"]));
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
    assert_eq!(host_max_run(&s), 6900);
    assert_eq!(host_max_run(&steps(false, &["scraps".into()])), 2100);
    assert_eq!(host_max_run(&steps(false, &["scraps".into(), "build_caches".into()])), 3900);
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
fn hosts_in_use_get_no_job_and_no_ssh_for_every_reason() {
    let (_tmp, ws, conn) = scratch(true);
    let local = local_host(&ws);
    for reason in ["exclusive_held", "serving_lock_held", "exclusive_queued", "serving_lock_queued", "unmapped_exclusive"] {
        let mut calls = 0;
        let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> {
            calls += 1;
            Ok(1)
        };
        for host in ["kakapo", local.as_str()] {
            let map = with_used(&ws, host, reason);
            let (s, v) = post_run(&ws, &conn, host, &json!({ "kinds": ["scraps"], "request_id": format!("r{reason}").replace('_', "") }), None, &mut launch, &mut || Ok(map.clone()));
            assert_eq!((s, v["code"].as_str(), v["reason"].as_str()), (409, Some("host_in_use"), Some(reason)), "{host} {reason}");
            let (s, _) = post_plan(&ws, host, &json!({ "kinds": ["scraps"] }), &mut launch, &mut || Ok(map.clone()), false);
            assert_eq!(s, 409, "preview {host} {reason}");
        }
        assert_eq!(calls, 0, "{reason}");
    }
    // The in-use source cannot be read: nothing starts.
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("launched") };
    let (s, v) = post_run(&ws, &conn, "kakapo", &json!({ "kinds": ["scraps"], "request_id": "abcdefgh0001" }), None, &mut launch, &mut || anyhow::bail!("db locked"));
    assert_eq!((s, v["code"].as_str()), (503, Some("in_use_unknown")));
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
    let mut m = meta_for("maxq", "earlier0001", "host-gc-apply-maxq-earlier0001", &["scraps".into()], 3, None, None);
    m.state = "launched".into();
    m.job_id = Some(maxq_job);
    write_json(&meta_path(&ws, "maxq", "earlier0001"), &m).unwrap();
    let map = with_used(&ws, "kakapo", "exclusive_held");
    let mut calls = Calls::new();
    let body = json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "batch00000001" });
    let (s, v) = {
        let mut launch = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
            let b = read_json(&batch_path(&ws, "batch00000001")).unwrap();
            assert_eq!(b["status"], "launching", "the batch file is written before the launch loop");
            calls.push((name.to_string(), cmd, max));
            Ok(add_job(&conn, name, "running"))
        };
        post_batch(&ws, &conn, &body, Some("ui-0123456789abcdef"), &mut launch, &mut || Ok(map.clone()))
    };
    assert_eq!(s, 200, "{v}");
    let names: Vec<&str> = calls.iter().map(|c| c.0.as_str()).collect();
    assert_eq!(names, [format!("host-gc-apply-{}-batch00000001", slug(&local)).as_str(), "host-gc-apply-group-sparks-batch00000001"]);
    let group = &calls[1];
    assert_eq!(group.1[3..], ["gc", "--apply", "--host", "ostrich,dodo,emu", "--kinds", "scraps", "--older-than-hours", "3", "--request", "batch00000001",
                              "--actor", "operator-ui", "--session", "ui-0123456789abcdef"].map(String::from));
    assert_eq!(group.2, 3 * 2100 + 300, "the group's --max-run is its hosts' budgets plus 300 s");
    assert_eq!(calls[0].2, 1800 + 1500 + 300, "this host: the engine's scraps, then its own scraps kinds");
    assert!(calls[0].1.contains(&"scraps,builds,worktrees,task-caches,tmp".to_string()), "{:?}", calls[0].1);
    let row = |h: &str| v["hosts"].as_array().unwrap().iter().find(|r| r["host"] == h).cloned().unwrap();
    assert_eq!((row("maxq")["state"].as_str(), row("maxq")["job_id"].as_i64()), (Some("busy"), Some(maxq_job)));
    assert_eq!((row("kakapo")["state"].as_str(), row("kakapo")["reason"].as_str(), row("kakapo")["detail"].as_str()), (Some("skipped"), Some("exclusive_held"), Some("claude job #10290")));
    for h in SPARKS {
        assert_eq!((row(h)["state"].as_str(), row(h)["group"].as_str(), row(h)["job_id"].as_i64()), (Some("queued"), Some("sparks"), row("ostrich")["job_id"].as_i64()));
        let m = read_meta(&ws, h, "batch00000001").unwrap();
        assert_eq!((m.state.as_str(), m.group.as_deref(), m.batch_id.as_deref()), ("launched", Some("sparks"), Some("batch00000001")));
    }
    // The same press again is the same batch; other contents under that id are refused; a second batch waits.
    let n = calls.len();
    let mut launch = |_: &str, _: Vec<String>, _: u64| -> Result<i64> { panic!("a second launch") };
    let (s, again) = post_batch(&ws, &conn, &body, None, &mut launch, &mut || Ok(map.clone()));
    assert_eq!((s, again["already_received"].as_bool(), again["batch_id"].as_str()), (200, Some(true), Some("batch00000001")));
    let changed = json!({ "scopes": ["scraps", "build_caches"], "older_than_hours": 3, "request_id": "batch00000001", "confirm": "build_caches" });
    assert_eq!(post_batch(&ws, &conn, &changed, None, &mut launch, &mut || Ok(map.clone())).1["code"], "request_id_conflict");
    let next = json!({ "scopes": ["scraps"], "older_than_hours": 3, "request_id": "batch00000002" });
    assert_eq!(post_batch(&ws, &conn, &next, None, &mut launch, &mut || Ok(map.clone())).1["code"], "busy");
    assert_eq!(calls.len(), n);
    // Waiting members are queued; the newest batch, the snapshot and a single press all find them through their meta.
    let (_, g) = get_batch(&ws, &conn);
    assert_eq!((g["state"].as_str(), g["totals"]["queued"].as_u64(), g["totals"]["skipped"].as_u64()), (Some("running"), Some(4), Some(2)), "{g}");
    let snap = snapshot_section(&ws, &conn, Ok(map.clone()));
    assert_eq!((snap["dodo"]["state"].as_str(), snap["dodo"]["job_id"].as_i64(), snap["dodo"]["batch_id"].as_str()), (Some("queued"), row("dodo")["job_id"].as_i64(), Some("batch00000001")));
    assert_eq!((snap["kakapo"]["state"].as_str(), snap["kakapo"]["in_use"].as_bool(), snap["kakapo"]["in_use_reason"].as_str()), (Some("idle"), Some(true), Some("exclusive_held")));
    assert_eq!(get_apply(&ws, &conn, "emu").1["group"], "sparks");
    let (s, b) = post_run(&ws, &conn, "dodo", &json!({ "kinds": ["scraps"], "request_id": "single000001" }), None, &mut launch, &mut || Ok(free_map(&ws)));
    assert_eq!((s, b["code"].as_str(), b["job_id"].as_i64()), (409, Some("busy"), row("dodo")["job_id"].as_i64()));
    // The group reaches dodo: it runs, the rest still wait.
    write_json(&progress_path(&ws, "dodo", "batch00000001"), &json!({ "step_started": now_iso(), "steps": [{ "key": "engine_scraps", "scope": "scraps", "status": "running" }] })).unwrap();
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
        let (s, v) = post_batch(&ws, &conn, &body, None, &mut launch, &mut || Ok(free_map(&ws)));
        assert_eq!((s, v["code"].as_str()), (400, Some(code)), "{body}");
    }
    for body in [json!({ "kinds": ["build_caches"], "request_id": "abcdefgh0001" }), json!({ "kinds": ["scraps", "build_caches"], "request_id": "abcdefgh0001", "confirm": "yes" })] {
        assert_eq!(post_run(&ws, &conn, "maxq", &body, None, &mut launch, &mut || Ok(free_map(&ws))).1["code"], "confirm_required");
    }
    assert!(!batch_path(&ws, "batch00000001").exists() && !meta_path(&ws, "maxq", "abcdefgh0001").exists(), "a refusal writes nothing");
    // With the confirm the build caches run, in order after scraps; a preview of them never needs it.
    let mut calls = Calls::new();
    let mut rec = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
        calls.push((name.to_string(), cmd, max));
        Ok(add_job(&conn, name, "running"))
    };
    let (s, _) = post_run(&ws, &conn, "maxq", &json!({ "kinds": ["build_caches", "scraps"], "request_id": "abcdefgh0001", "confirm": "build_caches" }), None, &mut rec, &mut || Ok(free_map(&ws)));
    assert_eq!(s, 200);
    let (s, _) = post_plan(&ws, "kakapo", &json!({ "kinds": ["build_caches"], "older_than_hours": 3 }), &mut rec, &mut || Ok(free_map(&ws)), false);
    assert_eq!(s, 200);
    // An age outside 3 hours..10 years is refused on a host; every age in it is accepted.
    for (h, ok) in [(2, false), (3, true), (gc::MAX_AGE_HOURS, true), (gc::MAX_AGE_HOURS + 1, false)] {
        let (s, _) = post_plan(&ws, "kakapo", &json!({ "kinds": ["scraps"], "older_than_hours": h }), &mut rec, &mut || Ok(free_map(&ws)), false);
        assert_eq!(s == 200, ok, "{h}");
    }
    assert!(calls[0].1.contains(&"scraps,build_caches".to_string()) && calls[0].2 == 3900, "{:?}", calls[0]);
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
    let args = ApplyArgs { hosts: SPARKS.iter().map(|s| s.to_string()).collect(), kinds: vec!["scraps".into(), "build_caches".into()], older_than_hours: 3, request_id: "group0000001".into(), actor: who.clone() };
    assert_eq!(run_apply(&ws, &mut conn, &args, &eng, &mut || Ok(map.clone())).unwrap(), 0);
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
            assert!(line.contains("--plan-in ") && line.contains("--apply-timeout 1500") && line.contains("--remote-timeout 300"), "{line}");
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
    // The report taught the server this host's classes and stores.
    let k = host_kinds(&ws, "ostrich");
    assert_eq!((k.probed, k.kinds[1]["stores"].clone()), (true, json!(["kache/aarch64", "sccache", "jit"])));
}

#[test]
fn every_engine_status_maps_to_its_host_result() {
    let (_tmp, ws, mut conn) = scratch(true);
    let eng = engine(&ws);
    for (i, (mode, st, reason, want, want_reason)) in [
        ("plan", "lock_busy", Some("cache_gc_lock_held"), "lock_busy", Some("cache_gc_lock_held")),
        ("plan", "lock_busy", Some("peerswarm_gc_lock_held"), "lock_busy", Some("gc_lock_held")),
        ("plan", "skipped", Some("exclusive_lease_held"), "skipped", Some("exclusive_held")),
        ("plan", "error", None, "error", None),
        ("plan", "noreport", None, "error", None),
        ("apply", "apply_timeout_deletions_unknown", None, "unknown", None),
        ("apply", "noreport", None, "unknown", None),
        ("apply", "partial_error", None, "partial_error", None),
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
        let args = ApplyArgs { hosts: vec!["kakapo".into()], kinds: vec!["scraps".into(), "build_caches".into()], older_than_hours: 3, request_id: rid.clone(), actor: actor(&ws) };
        let mut m = meta_for("kakapo", &rid, &format!("host-gc-apply-kakapo-{rid}"), &args.kinds, 3, None, None);
        let job = add_job(&conn, &m.job_name.clone(), "running");
        m.state = "launched".into();
        m.job_id = Some(job);
        write_json(&meta_path(&ws, "kakapo", &rid), &m).unwrap();
        run_apply(&ws, &mut conn, &args, &eng, &mut || Ok(free_map(&ws))).unwrap();
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![job]).unwrap();
        let r = read_json(&summary_path(&ws, "kakapo", &rid)).unwrap()["result"].clone();
        assert_eq!((r["status"].as_str(), r["skip_reason"].as_str()), (Some(want), want_reason), "{st}: {r}");
        assert_eq!(r["steps"][1]["status"], if want == "partial_error" { "ok" } else { "not_run" }, "{st}");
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
    let args = |rid: &str| ApplyArgs { hosts: vec![local.clone()], kinds: vec!["tmp".into(), "kache".into()], older_than_hours: 3, request_id: rid.into(), actor: actor(&ws) };
    run_apply(&ws, &mut conn, &args("native000001"), &eng, &mut || Ok(free_map(&ws))).unwrap();
    let r = read_json(&summary_path(&ws, &local, "native000001")).unwrap()["result"].clone();
    assert_eq!((r["status"].as_str(), r["skip_reason"].as_str(), r["steps"][1]["status"].as_str()), (Some("lock_busy"), Some("cache_gc_lock_held"), Some("not_run")), "{r}");
    assert!(scratch_dir.exists());
    drop(held);
    // Free: the old scratch folder goes, kache (no store here) after it.
    run_apply(&ws, &mut conn, &args("native000002"), &eng, &mut || Ok(free_map(&ws))).unwrap();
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
    let mut m = meta_for("maxq", rid, "j", &["scraps".into()], 3, None, group.then_some("sparks"));
    if let Some(st) = job {
        m.job_id = Some(add_job(conn, &format!("host-gc-apply-maxq-{rid}"), st));
        m.state = "launched".into();
    }
    write_json(&meta_path(ws, "maxq", rid), &m).unwrap();
    if progress_started {
        write_json(&progress_path(ws, "maxq", rid), &json!({ "step_started": now_iso(), "steps": [] })).unwrap();
    }
    if let Some(r) = summary {
        write_json(&summary_path(ws, "maxq", rid), &json!({ "result": r, "finished_at": now_iso() })).unwrap();
    }
    let job = m.job_id.and_then(|id| job_by_id(conn, id));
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
    ] {
        assert_eq!(meta_case(&ws, &conn, rid, job, group, started, summary).state, want, "{rid}");
    }
    // A meta left at launching with no job after a restart reads as failed (was not started).
    let mut m = meta_for("maxq", "case000017", "j", &["scraps".into()], 3, None, None);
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
    write_json(&summary_path(&ws, "kakapo", "big0000001"), &json!({ "result": res })).unwrap();
    let mut m = meta_for("kakapo", "big0000001", "j", &["scraps".into()], 3, None, None);
    m.job_id = Some(add_job(&conn, "host-gc-apply-kakapo-big0000001", "succeeded"));
    write_json(&meta_path(&ws, "kakapo", "big0000001"), &m).unwrap();
    assert!(serde_json::to_vec(&get_apply(&ws, &conn, "kakapo").1).unwrap().len() <= REPLY_MAX);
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
    assert_eq!(s["maxq"]["scopes"], json!(["scraps", "build_caches"]));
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
    scan_remote(&ws, "kakapo", &out, &mut || Ok(free_map(&ws)), &ssh.display().to_string()).unwrap();
    let call = std::fs::read_to_string(&log).unwrap();
    assert!(call.starts_with("-o BatchMode=yes -o ConnectTimeout=8 -- kakapo R=\"$HOME\"/'Developer/host585/peerswarm.state/caches';"), "{call}");
    let v = read_json(&out).unwrap();
    let cat = |k: &str| v["categories"].as_array().unwrap().iter().find(|c| c["key"] == k).cloned().unwrap();
    assert_eq!((cat("kache")["gc_kind"].as_str(), cat("builds")["gc_kind"].as_str(), cat("models")["gc_kind"].clone()), (Some("build_caches"), Some("scraps"), Value::Null));
    assert_eq!((cat("builds")["bytes"].as_u64(), cat("builds")["entries"].as_u64(), cat("builds")["largest"][0]["name"].as_str()), (Some(1000), Some(2), Some("wip-a")));
    assert_eq!((v["disk"]["total_bytes"].as_u64(), v["disk"]["free_bytes"].as_u64(), v["containers"][0]["name"].as_str()), (Some(983000000000), Some(212000000000), Some("wip-codex")));
    assert!(!v.to_string().contains("/home/"));
    // In use: no SSH, the cached numbers stay, and the page is told it was skipped.
    scan_remote(&ws, "kakapo", &out, &mut || Ok(with_used(&ws, "kakapo", "exclusive_held")), &ssh.display().to_string()).unwrap();
    assert_eq!(std::fs::read_to_string(&log).unwrap().lines().count(), 1, "no second ssh");
    let cached = read_json(&out).unwrap();
    assert_eq!((cached["disk"].clone(), cached["categories"].clone()), (v["disk"].clone(), v["categories"].clone()));
    let page = storage_view(&ws, &conn, "kakapo", Some(cached), "ready", Some(7));
    assert_eq!((page["state"].as_str(), page["skip_reason"].as_str(), page["stale"].as_bool()), (Some("skipped"), Some("exclusive_held"), Some(false)));
    // A cleanup that removed something after the measurement makes it stale.
    let mut m = meta_for("kakapo", "after00001", "j", &["scraps".into()], 3, None, None);
    m.job_id = Some(add_job(&conn, "host-gc-apply-kakapo-after00001", "succeeded"));
    write_json(&meta_path(&ws, "kakapo", "after00001"), &m).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    write_json(&summary_path(&ws, "kakapo", "after00001"), &json!({ "finished_at": now_iso(), "result": { "status": "ok", "removed_total": 2, "freed_bytes": 9 } })).unwrap();
    let page = storage_view(&ws, &conn, "kakapo", read_json(&out), "ready", Some(7));
    assert_eq!(page["stale_reason"], "cleanup_since");
    // Not a configured remote host: refused before anything runs.
    assert!(scan_remote(&ws, "nowhere", &out, &mut || Ok(free_map(&ws)), "/bin/false").is_err());
}
