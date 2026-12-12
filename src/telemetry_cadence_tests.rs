//! Tests for the GPU telemetry cadence check (#676), against a made-up telemetry DB with the real `samples` table.

use super::*;
use tempfile::tempdir;

const NOW: i64 = 1_797_000_000_000;
const SEC: i64 = 1_000;

fn test_ws_and_db() -> (tempfile::TempDir, Workspace, Connection, PathBuf) {
    let dir = tempdir().unwrap();
    let ext = dir.path().join("gpu_monitor.db");
    let cfg = format!(
        r#"
[project]
name = "testproj"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[health]
auto_nudge_on_mail = false

[telemetry]
external_gpu_db = "{}"
host_aliases = {{ local = "raptor", oliver = "maxq" }}
"#,
        ext.display()
    );
    std::fs::write(dir.path().join("peerswarm.toml"), cfg).unwrap();
    let ws = Workspace::discover(Some(dir.path())).unwrap();
    crate::state::init_workspace(&ws, true).unwrap();
    let conn = crate::db::open_db(&ws.db_path).unwrap();
    conn.execute("UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'", []).unwrap();
    let e = Connection::open(&ext).unwrap();
    // The table as gpu-powerd-webui makes it.
    e.execute_batch(
        "CREATE TABLE samples (
            ts INTEGER NOT NULL, host TEXT NOT NULL, gpu INTEGER NOT NULL, name TEXT, temp REAL, util REAL,
            mem_used REAL, mem_total REAL, power REAL, mem_unified INTEGER NOT NULL DEFAULT 0,
            power_limit REAL, power_draw REAL, power_instant REAL, power_cap_avg REAL,
            PRIMARY KEY (ts, host, gpu));
         CREATE INDEX idx_ts ON samples(ts);
         CREATE INDEX idx_host_ts ON samples(host, ts);",
    )
    .unwrap();
    (dir, ws, conn, ext)
}

/// One sample every `every_s` seconds for `host` in `[from, to)` (ms), on `gpus` GPUs.
fn fill(ext: &Path, host: &str, from: i64, to: i64, every_s: i64, gpus: i64) {
    let mut e = Connection::open(ext).unwrap();
    let tx = e.transaction().unwrap();
    let mut ts = from;
    while ts < to {
        for g in 0..gpus {
            tx.execute("INSERT OR IGNORE INTO samples (ts, host, gpu, name, util) VALUES (?1, ?2, ?3, 'RTX', 5.0)", params![ts, host, g]).unwrap();
        }
        ts += every_s * SEC;
    }
    tx.commit().unwrap();
}

/// A day of steady 20 s samples (180 an hour) up to `until` for each host.
fn steady(ext: &Path, hosts: &[&str], until: i64) {
    for h in hosts {
        fill(ext, h, NOW - 25 * HOUR_MS, until, 20, 1);
    }
}

fn mail_rows(conn: &Connection) -> Vec<(String, String, String, String, String)> {
    let mut stmt = conn.prepare("SELECT from_peer, to_peer, kind, priority, subject FROM messages ORDER BY id").unwrap();
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).unwrap();
    rows.map(|r| r.unwrap()).collect()
}

fn status_of(health: &[HostHealth], host: &str) -> String {
    health.iter().find(|h| h.host == host).map(|h| h.status.clone()).unwrap_or_else(|| "absent".to_string())
}

fn samples(host: &str, recent: u32, hourly: &[u32], last_ago_ms: i64) -> HostSamples {
    samples_at(NOW, host, recent, hourly, last_ago_ms)
}

fn samples_at(now: i64, host: &str, recent: u32, hourly: &[u32], last_ago_ms: i64) -> HostSamples {
    HostSamples { host: host.to_string(), last_ts_ms: now - last_ago_ms, recent, hourly: hourly.to_vec() }
}

#[test]
fn read_samples_counts_sample_times_not_gpu_rows_and_splits_the_window_from_the_hours_before() {
    let (_d, _ws, _conn, ext) = test_ws_and_db();
    // Two GPUs, a sample every 20 s for three hours up to now.
    fill(&ext, "kiwi", NOW - 3 * HOUR_MS, NOW, 20, 2);
    // A host older than the 24.5 hours read is not there at all.
    fill(&ext, "gone", NOW - 30 * HOUR_MS, NOW - 26 * HOUR_MS, 20, 1);
    let got = read_samples(&open_read_only(&ext).unwrap(), NOW).unwrap();
    assert_eq!(got.len(), 1, "{got:?}");
    let k = &got[0];
    assert_eq!((k.host.as_str(), k.recent), ("kiwi", 90), "30 minutes at 20 s is 90 sample times, whatever the GPU count");
    assert_eq!(k.hourly, vec![180, 180, 90], "the two and a half hours before the window, newest first");
    assert_eq!(k.last_ts_ms, NOW - 20 * SEC);
}

#[test]
fn the_telemetry_db_is_opened_read_only() {
    let (_d, _ws, _conn, ext) = test_ws_and_db();
    fill(&ext, "kiwi", NOW - HOUR_MS, NOW, 20, 1);
    let ro = open_read_only(&ext).unwrap();
    assert!(ro.execute("DELETE FROM samples", []).is_err(), "a write through this connection must fail");
    assert!(ro.execute("INSERT INTO samples (ts, host, gpu) VALUES (1, 'x', 0)", []).is_err());
}

#[test]
fn a_host_with_too_little_history_has_no_baseline_and_is_never_degraded() {
    // Two earlier hours only: under MIN_BASELINE_HOURS. Its rate is a third of what it was, and of the other hosts'.
    let s = vec![samples("new", 30, &[180, 180], 20 * SEC), samples("a", 90, &[180; 24], 20 * SEC), samples("b", 90, &[180; 24], 20 * SEC)];
    let (state, health, changes) = step(&s, &State::new(), NOW);
    let n = &health[0];
    assert_eq!((n.status.as_str(), n.baseline_per_hour, n.rate_per_hour), ("ok", None, 60.0));
    assert!(changes.is_empty(), "{changes:?}");
    assert_eq!(state["new"].status, "ok");
    // It still counts as missing once its samples stop.
    let s = vec![samples("new", 0, &[180, 180], 6 * MIN_MS)];
    let (_, health, changes) = step(&s, &state, NOW);
    assert_eq!(health[0].status, "missing");
    assert_eq!(changes[0].change, Change::Missing);
}

#[test]
fn degraded_is_under_half_the_baseline_and_clears_only_at_seven_tenths() {
    let at = |recent: u32, prev: &State| step(&[samples("h", recent, &[180; 24], 20 * SEC)], prev, NOW);
    // 180/h is 90 in the window. 45 is exactly half: not under it.
    let (ok_state, health, changes) = at(45, &State::new());
    assert_eq!((health[0].status.as_str(), changes.len()), ("ok", 0));
    assert_eq!(health[0].baseline_per_hour, Some(180.0));
    // 44 is under half.
    let (deg, health, changes) = at(44, &ok_state);
    assert_eq!((health[0].status.as_str(), changes.len()), ("degraded", 1));
    assert_eq!((changes[0].change, health[0].since_ms), (Change::Degraded, Some(NOW)));
    // 60% is not enough to clear an open episode, and sends nothing more.
    let (still, health, changes) = at(54, &deg);
    assert_eq!((health[0].status.as_str(), changes.len()), ("degraded", 0));
    assert_eq!(still["h"].since_ms, NOW);
    // The same 60% from ok is fine: the two limits differ.
    let (_, health, changes) = at(54, &ok_state);
    assert_eq!((health[0].status.as_str(), changes.len()), ("ok", 0));
    // 70% clears it.
    let (cleared, health, changes) = at(63, &still);
    assert_eq!((health[0].status.as_str(), changes.len()), ("ok", 1));
    assert_eq!((changes[0].change, changes[0].was.as_str(), changes[0].episode_since_ms), (Change::Recovered, "degraded", NOW));
    assert_eq!(cleared["h"], HostState { status: "ok".into(), since_ms: 0, baseline: None, missing_alerted: false, alerted_peer: None });
}

#[test]
fn a_long_episode_keeps_the_baseline_it_started_with() {
    let (deg, _, _) = step(&[samples("h", 30, &[180; 24], 20 * SEC)], &State::new(), NOW);
    assert_eq!(deg["h"].baseline, Some(180.0));
    // Twenty hours later most of its day is at the slow rate, so its median is 60/h. It must not look recovered.
    let mut day = vec![60u32; 20];
    day.extend([180u32; 4]);
    let later = NOW + 20 * HOUR_MS;
    let s = [HostSamples { host: "h".into(), last_ts_ms: later - 20 * SEC, recent: 30, hourly: day.clone() }];
    let (state, health, changes) = step(&s, &deg, later);
    assert_eq!((health[0].status.as_str(), health[0].baseline_per_hour, changes.len()), ("degraded", Some(180.0), 0));
    assert_eq!(state["h"].since_ms, NOW);
    // Without the saved episode the same counts would pass as normal: the limit the module comment names.
    let (_, health, _) = step(&s, &State::new(), later);
    assert_eq!(health[0].status, "ok");
}

#[test]
fn the_baseline_is_capped_by_what_the_other_hosts_manage_now() {
    // The collector slowed for everyone: 240/h through the day, 100/h now. Nobody is degraded.
    let all = |r: u32| vec![samples("a", r, &[240; 24], 20 * SEC), samples("b", r, &[240; 24], 20 * SEC), samples("c", r, &[240; 24], 20 * SEC)];
    let (_, health, changes) = step(&all(50), &State::new(), NOW);
    assert!(changes.is_empty(), "{changes:?}");
    assert!(health.iter().all(|h| h.status == "ok" && h.baseline_per_hour == Some(100.0)), "{health:?}");
    // One host at a third of the others is degraded against their rate (the 2026-12-12 maxq case: 48/h against 145/h).
    let mut s = all(72);
    s[0].recent = 24;
    let (_, health, changes) = step(&s, &State::new(), NOW);
    assert_eq!((status_of(&health, "a"), status_of(&health, "b"), changes.len()), ("degraded".into(), "ok".into(), 1));
    assert_eq!((health[0].rate_per_hour, health[0].baseline_per_hour), (48.0, Some(144.0)));
    // A host that is always slower than the rest is judged by its own history, not theirs.
    let s = vec![samples("slow", 30, &[60; 24], 50 * SEC), samples("b", 90, &[180; 24], 20 * SEC), samples("c", 90, &[180; 24], 20 * SEC)];
    let (_, health, changes) = step(&s, &State::new(), NOW);
    assert_eq!((health[0].status.as_str(), health[0].baseline_per_hour, changes.len()), ("ok", Some(60.0), 0));
    // A missing host is left out of the others' rate, and with one other left there is no cap.
    let s = vec![samples("a", 30, &[180; 24], 20 * SEC), samples("b", 0, &[180; 24], 9 * MIN_MS), samples("c", 20, &[180; 24], 20 * SEC)];
    let (_, health, _) = step(&s, &State::new(), NOW);
    assert_eq!((health[0].baseline_per_hour, status_of(&health, "a"), status_of(&health, "b")), (Some(180.0), "degraded".into(), "missing".into()));
}

#[test]
fn missing_then_degraded_then_ok_is_one_episode_with_one_alert_and_one_note() {
    let h = |recent: u32, ago: i64| [samples("h", recent, &[180; 24], ago)];
    let at = |now: i64, recent: u32, ago: i64| [samples_at(now, "h", recent, &[180; 24], ago)];
    // Five minutes exactly is not yet missing.
    let (ok, health, changes) = step(&h(75, 5 * MIN_MS), &State::new(), NOW);
    assert_eq!((health[0].status.as_str(), changes.len()), ("ok", 0));
    let (gone, health, changes) = step(&h(74, 5 * MIN_MS + 1), &ok, NOW);
    assert_eq!((health[0].status.as_str(), changes.len()), ("missing", 1));
    assert_eq!(changes[0].change, Change::Missing);
    assert!(gone["h"].missing_alerted);
    // Still missing a minute later: nothing more.
    let (gone2, _, changes) = step(&at(NOW + MIN_MS, 70, 6 * MIN_MS), &gone, NOW + MIN_MS);
    assert!(changes.is_empty());
    // It reports again, but its 30 minutes are thin: degraded, in the same episode, with no message.
    let (back, health, changes) = step(&at(NOW + 20 * MIN_MS, 9, 10 * SEC), &gone2, NOW + 20 * MIN_MS);
    assert_eq!((health[0].status.as_str(), health[0].since_ms, changes.len()), ("degraded", Some(NOW), 0));
    // It drops out again inside the episode: no second "missing" alert.
    let (again, health, changes) = step(&at(NOW + 26 * MIN_MS, 9, 6 * MIN_MS), &back, NOW + 26 * MIN_MS);
    assert_eq!((health[0].status.as_str(), changes.len()), ("missing", 0));
    // Back at full rate: one note, which says how long and what it was.
    let (done, health, changes) = step(&at(NOW + 70 * MIN_MS, 90, 10 * SEC), &again, NOW + 70 * MIN_MS);
    assert_eq!((health[0].status.as_str(), changes.len()), ("ok", 1));
    assert_eq!((changes[0].change, changes[0].was.as_str(), changes[0].episode_since_ms), (Change::Recovered, "missing", NOW));
    assert!(!done["h"].missing_alerted);
}

#[test]
fn a_degraded_host_that_goes_missing_gets_one_more_alert() {
    let (deg, _, changes) = step(&[samples("h", 30, &[180; 24], 20 * SEC)], &State::new(), NOW);
    assert_eq!(changes[0].change, Change::Degraded);
    let (gone, health, changes) = step(&[samples_at(NOW + 10 * MIN_MS, "h", 20, &[180; 24], 7 * MIN_MS)], &deg, NOW + 10 * MIN_MS);
    assert_eq!((health[0].status.as_str(), changes.len()), ("missing", 1));
    assert_eq!((changes[0].change, changes[0].was.as_str()), (Change::Missing, "degraded"));
    assert_eq!(gone["h"].since_ms, NOW, "the episode keeps its start");
    let (_, _, changes) = step(&[samples_at(NOW + 11 * MIN_MS, "h", 10, &[180; 24], 8 * MIN_MS)], &gone, NOW + 11 * MIN_MS);
    assert!(changes.is_empty());
}

#[test]
fn a_host_that_left_the_db_is_dropped_from_the_state() {
    let (gone, _, _) = step(&[samples("h", 0, &[180; 24], 9 * MIN_MS), samples("k", 90, &[180; 24], 20 * SEC)], &State::new(), NOW);
    assert_eq!(gone["h"].status, "missing");
    let (state, health, changes) = step(&[samples_at(NOW + 25 * HOUR_MS, "k", 90, &[180; 24], 20 * SEC)], &gone, NOW + 25 * HOUR_MS);
    assert!(!state.contains_key("h") && health.len() == 1 && changes.is_empty());
}

#[test]
fn degrade_alerts_once_then_recovery_sends_one_note() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    // Three hosts steady for a day. "oliver" (maxq) then slows to one sample every 75 s for the last 40 minutes.
    steady(&ext, &["local", "kiwi"], NOW);
    steady(&ext, &["oliver"], NOW - 40 * MIN_MS);
    fill(&ext, "oliver", NOW - 40 * MIN_MS, NOW, 75, 1);

    let changes = evaluate_at(&ws, &conn, &ext, NOW).unwrap();
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!((changes[0].change, changes[0].health.host.as_str()), (Change::Degraded, "oliver"));
    assert_eq!(changes[0].health.rate_per_hour, 48.0);
    assert_eq!(changes[0].health.baseline_per_hour, Some(180.0));
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2, "{rows:?}");
    // The duty steward is whichever coordinator the scheduler picks; the operator's copy goes through the same one.
    let steward = rows[0].1.clone();
    assert!(ws.config.peers.contains_key(&steward), "{steward}");
    assert_eq!(rows[0], ("watchdog".into(), steward.clone(), "alert".into(), "high".into(), "GPU telemetry degraded: maxq".into()));
    assert_eq!(rows[1], (steward.clone(), "operator".into(), "chat".into(), "high".into(), "[GPU telemetry — automated] GPU telemetry degraded: maxq".into()));
    let body: String = conn.query_row("SELECT body FROM messages WHERE to_peer = 'operator'", [], |r| r.get(0)).unwrap();
    assert!(body.contains("maxq (oliver in the telemetry DB): degraded. 48 samples/h over the last 30 min, against a usual 180/h (27%)."), "{body}");
    assert!(body.contains(&format!("{steward} did not write it")), "{body}");
    // An operator copy is a chat message: it never makes a decision card.
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM operator_asks", [], |r| r.get::<_, i64>(0)).unwrap(), 0);

    // The dashboard's view: the name the dashboard uses, the measured and usual rates, since when.
    let health = health(&ws, &conn);
    let hosts = annotate(&ws, Vec::new(), &health);
    assert!(hosts.is_empty(), "a host that still reports gets no made-up entry");
    assert_eq!(status_of(&health, "oliver"), "degraded");

    // The next passes, and a restarted server (the state is in the database), send nothing more.
    for h in ["local", "kiwi"] {
        fill(&ext, h, NOW, NOW + 10 * MIN_MS, 20, 1);
    }
    fill(&ext, "oliver", NOW, NOW + 10 * MIN_MS, 75, 1);
    for mins in [1, 2, 10] {
        assert!(evaluate_at(&ws, &conn, &ext, NOW + mins * MIN_MS).unwrap().is_empty());
    }
    let conn2 = crate::db::open_db(&ws.db_path).unwrap();
    assert!(evaluate_at(&ws, &conn2, &ext, NOW + 10 * MIN_MS).unwrap().is_empty());
    assert_eq!(mail_rows(&conn).len(), 2);
    assert_eq!(load_state(&conn)["oliver"].since_ms, NOW);
    assert_eq!(load_state(&conn)["oliver"].alerted_peer, Some(steward.clone()));

    // It comes back at full rate. Forty minutes later the window is clean: one note, quiet, to the coordinator that got
    // the alert (whoever is duty steward by then), so the operator reads both in one thread.
    let later = NOW + 50 * MIN_MS;
    for h in ["local", "kiwi", "oliver"] {
        fill(&ext, h, NOW + 10 * MIN_MS, later, 20, 1);
    }
    let changes = evaluate_at(&ws, &conn, &ext, later).unwrap();
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!((changes[0].change, changes[0].was.as_str()), (Change::Recovered, "degraded"));
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(rows[2], ("watchdog".into(), steward.clone(), "status".into(), "normal".into(), "GPU telemetry recovered: maxq".into()));
    assert_eq!(rows[3], (steward, "operator".into(), "chat".into(), "normal".into(), "[GPU telemetry — automated] GPU telemetry recovered: maxq".into()));
    let body: String = conn.query_row("SELECT body FROM messages WHERE id = (SELECT MAX(id) FROM messages)", [], |r| r.get(0)).unwrap();
    assert!(body.contains("maxq (oliver in the telemetry DB): recovered. 180 samples/h over the last 30 min, against a usual 180/h, after 50 min degraded."), "{body}");
    assert!(evaluate_at(&ws, &conn, &ext, later).unwrap().is_empty());
    assert_eq!(load_state(&conn)["oliver"].status, "ok");
}

#[test]
fn a_missing_host_alerts_once_and_keeps_a_place_on_the_page() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    steady(&ext, &["local", "kiwi"], NOW);
    steady(&ext, &["emu"], NOW - 4 * MIN_MS);
    // Four minutes without a sample: not missing yet.
    assert!(evaluate_at(&ws, &conn, &ext, NOW).unwrap().is_empty());
    assert!(mail_rows(&conn).is_empty());
    for h in ["local", "kiwi"] {
        fill(&ext, h, NOW, NOW + 2 * MIN_MS, 20, 1);
    }
    let changes = evaluate_at(&ws, &conn, &ext, NOW + 2 * MIN_MS).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!((changes[0].change, changes[0].health.host.as_str()), (Change::Missing, "emu"));
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].4, "GPU telemetry missing: emu");
    let body: String = conn.query_row("SELECT body FROM messages WHERE id = 1", [], |r| r.get(0)).unwrap();
    assert!(body.contains("- emu: missing. No GPU sample for 6 min (last at "), "{body}");
    assert!(!body.contains("collector"), "one host of three: the collector is not blamed. {body}");
    for h in ["local", "kiwi"] {
        fill(&ext, h, NOW + 2 * MIN_MS, NOW + 3 * MIN_MS, 20, 1);
    }
    assert!(evaluate_at(&ws, &conn, &ext, NOW + 3 * MIN_MS).unwrap().is_empty());
    assert_eq!(mail_rows(&conn).len(), 2);

    // The page: emu has no host entry any more (nothing in 3 minutes), so it gets one that says missing.
    let reporting = vec![ExternalHostTelemetry {
        host: "raptor".into(), cpu_pct: Some(12.0), ram_available_gib: Some(100.0), ram_total_gib: Some(252.0),
        disks: Vec::new(), updated_ts_ms: NOW, telemetry_status: None, telemetry_cadence: None,
    }];
    let hosts = annotate(&ws, reporting, &health(&ws, &conn));
    let v = serde_json::to_value(&hosts).unwrap();
    assert_eq!(v.as_array().unwrap().iter().map(|h| h["host"].as_str().unwrap()).collect::<Vec<_>>(), ["emu", "raptor"], "kiwi sent no host entry and is ok, so none is made");
    assert_eq!(v[0]["telemetry_status"], "missing");
    assert_eq!(v[0]["cpu_pct"], serde_json::Value::Null);
    assert_eq!(v[0]["telemetry_cadence"]["last_sample_ts_ms"], NOW - 4 * MIN_MS - 20 * SEC);
    assert_eq!(v[0]["telemetry_cadence"]["window_mins"], 30);
    assert!(v[0]["telemetry_cadence"]["since"].as_str().unwrap().ends_with('Z'));
    // "local" in the DB is raptor on the page.
    assert_eq!(v[1]["telemetry_status"], "ok");
    assert_eq!(v[1]["telemetry_cadence"]["rate_per_hour"], 180.0);
    assert_eq!(v[1]["telemetry_cadence"]["baseline_per_hour"], 180.0);
    assert!(v[1]["telemetry_cadence"].get("since").is_none());
}

#[test]
fn every_host_missing_is_one_message_that_names_the_collector() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    steady(&ext, &["local", "kiwi", "emu", "dodo"], NOW - 10 * MIN_MS);
    let changes = evaluate_at(&ws, &conn, &ext, NOW).unwrap();
    assert_eq!(changes.len(), 4);
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2, "one alert to the steward and one copy to the operator, not one per host: {rows:?}");
    assert_eq!(rows[0].4, "GPU telemetry missing: 4 hosts");
    let body: String = conn.query_row("SELECT body FROM messages WHERE id = 1", [], |r| r.get(0)).unwrap();
    assert_eq!(body.matches(": missing. No GPU sample for 10 min").count(), 4, "{body}");
    assert!(body.contains("the collector (gpu-powerd-webui) may have stopped"), "{body}");
}

#[test]
fn nothing_is_checked_when_it_is_turned_off_or_there_is_no_db() {
    let (_d, mut ws, conn, ext) = test_ws_and_db();
    steady(&ext, &["local", "kiwi"], NOW - 10 * MIN_MS);
    ws.config.telemetry.cadence_alert = false;
    assert!(evaluate(&ws, &conn).unwrap().is_empty());
    assert!(health(&ws, &conn).is_empty());
    ws.config.telemetry.cadence_alert = true;
    ws.config.telemetry.external_gpu_db = Some(ext.with_extension("absent").display().to_string());
    assert!(evaluate(&ws, &conn).unwrap().is_empty());
    assert!(health(&ws, &conn).is_empty());
    ws.config.telemetry.external_gpu_db = None;
    assert!(evaluate(&ws, &conn).unwrap().is_empty());
    assert!(mail_rows(&conn).is_empty());
    // An entry with nothing checked serializes with no telemetry fields at all.
    let plain = ExternalHostTelemetry { host: "raptor".into(), cpu_pct: None, ram_available_gib: None, ram_total_gib: None, disks: Vec::new(), updated_ts_ms: 1, telemetry_status: None, telemetry_cadence: None };
    let v = serde_json::to_value(&plain).unwrap();
    assert!(v.get("telemetry_status").is_none() && v.get("telemetry_cadence").is_none(), "{v}");
}

#[test]
fn the_collector_step_runs_at_most_once_a_minute_and_the_page_is_served_the_saved_result() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    // Real time here, because `evaluate` and `health` read the clock.
    let now = Utc::now().timestamp_millis();
    for h in ["local", "kiwi", "emu"] {
        fill(&ext, h, now - 6 * HOUR_MS, now - 10 * MIN_MS, 20, 1);
    }
    // The page asks first: it gets a reading, and that changes no state and sends nothing.
    assert_eq!(status_of(&health(&ws, &conn), "emu"), "missing");
    assert!(get_meta(&conn, STATE_KEY).is_none() && mail_rows(&conn).is_empty());
    // The collector's first pass still runs, and alerts.
    assert_eq!(evaluate(&ws, &conn).unwrap().len(), 3);
    assert_eq!(mail_rows(&conn).len(), 2);
    // Samples arrive again. Inside the minute nothing is read: no change is seen, and the page keeps the saved result.
    for h in ["local", "kiwi", "emu"] {
        fill(&ext, h, now - 10 * MIN_MS, now + MIN_MS, 20, 1);
    }
    assert!(evaluate(&ws, &conn).unwrap().is_empty());
    assert_eq!(status_of(&health(&ws, &conn), "emu"), "missing");
    assert_eq!(mail_rows(&conn).len(), 2);
}

#[test]
fn the_operator_copy_has_its_own_push_title() {
    let p = crate::push::build_chat_push_payload("claude", "[GPU telemetry — automated] GPU telemetry degraded: maxq", 7);
    assert_eq!(p["title"], "GPU telemetry (automated)");
    assert_eq!(p["body"], "[GPU telemetry — automated] GPU telemetry degraded: maxq");
    assert_eq!(p["url"], "/#chat/claude/7");
    assert_eq!(crate::push::build_chat_push_payload("claude", "done", 8)["title"], "claude replied");
}
