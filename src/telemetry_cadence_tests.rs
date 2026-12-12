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

/// A host that reports (last sample 20 s ago) with `recent` sample times in the window and a 180/h day behind it.
fn one(now: i64, recent: u32) -> [HostSamples; 1] {
    [samples_at(now, "h", recent, &[180; 24], 20 * SEC)]
}

/// Run a pass every 5 minutes from `from_min` to `to_min` (minutes after NOW) on what `at` returns for each time.
/// Returns the last state and every change, with the minute it was found.
fn passes(prev: &State, from_min: i64, to_min: i64, at: &dyn Fn(i64) -> Vec<HostSamples>) -> (State, Vec<(i64, Transition)>) {
    let (mut state, mut found) = (prev.clone(), Vec::new());
    let mut m = from_min;
    while m <= to_min {
        let now = NOW + m * MIN_MS;
        let (next, _, changes) = step(&at(now), &state, now);
        found.extend(changes.into_iter().map(|c| (m, c)));
        state = next;
        m += 5;
    }
    (state, found)
}

/// "h" degraded since NOW against 180/h: under half for the 30 minutes up to NOW.
fn degraded_h() -> State {
    let (state, found) = passes(&State::new(), -30, 0, &|now| one(now, 30).to_vec());
    assert_eq!(found.len(), 1);
    assert_eq!((found[0].0, found[0].1.change), (0, Change::Degraded));
    state
}

fn saved_state(conn: &Connection) -> Saved {
    load_saved(conn).expect("the saved state is readable")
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
    // The edges: a sample exactly at the window's start is in the window (it is one of the 90), one a millisecond
    // before is in the hour before, one exactly at the time of the check is left for the next pass, and one at the
    // far end of the 24.5 hours is read.
    let e = Connection::open(&ext).unwrap();
    for ts in [NOW - 30 * MIN_MS - 1, NOW, NOW - 30 * MIN_MS - 24 * HOUR_MS, NOW - 30 * MIN_MS - 24 * HOUR_MS - 1] {
        e.execute("INSERT INTO samples (ts, host, gpu) VALUES (?1, 'kiwi', 0)", params![ts]).unwrap();
    }
    let got = read_samples(&open_read_only(&ext).unwrap(), NOW).unwrap();
    assert_eq!((got[0].recent, got[0].last_ts_ms), (90, NOW - 20 * SEC));
    let next = read_samples(&open_read_only(&ext).unwrap(), NOW + 1).unwrap();
    assert_eq!((next[0].recent, next[0].last_ts_ms), (90, NOW), "a millisecond later it is read, and the one at the old start has left the window");
    assert_eq!(got[0].hourly, vec![181, 180, 90, 1], "the sample 24.5 hours back is the last one read; the one before it is not");
}

#[test]
fn samples_dated_after_the_check_are_not_read() {
    let (_d, _ws, _conn, ext) = test_ws_and_db();
    // kiwi reports normally. emu stopped ten minutes ago, but its clock was wrong: it left rows dated in the future.
    fill(&ext, "kiwi", NOW - 3 * HOUR_MS, NOW, 20, 1);
    fill(&ext, "emu", NOW - 3 * HOUR_MS, NOW - 10 * MIN_MS, 20, 1);
    fill(&ext, "emu", NOW, NOW + 2 * HOUR_MS, 5, 1);
    fill(&ext, "kiwi", NOW + 1, NOW + 20 * MIN_MS, 1, 1);
    // A host with nothing but future rows is not a host yet.
    fill(&ext, "ahead", NOW + MIN_MS, NOW + HOUR_MS, 20, 1);
    let got = read_samples(&open_read_only(&ext).unwrap(), NOW).unwrap();
    assert_eq!(got.iter().map(|h| h.host.as_str()).collect::<Vec<_>>(), ["emu", "kiwi"]);
    let (emu, kiwi) = (&got[0], &got[1]);
    assert_eq!((kiwi.recent, kiwi.last_ts_ms), (90, NOW - 20 * SEC), "future rows add nothing to the rate");
    assert_eq!((emu.recent, emu.last_ts_ms), (60, NOW - 10 * MIN_MS - 20 * SEC), "and are never the newest sample");
    let (_, health, changes) = step(&got, &State::new(), NOW);
    assert_eq!((status_of(&health, "emu"), status_of(&health, "kiwi")), ("missing".into(), "ok".into()), "so the host that stopped is seen as missing");
    assert_eq!(changes.len(), 1);
    // Ten minutes on, the rows that were in the future then are read like any others.
    let got = read_samples(&open_read_only(&ext).unwrap(), NOW + 10 * MIN_MS).unwrap();
    assert_eq!(got.iter().map(|h| h.host.as_str()).collect::<Vec<_>>(), ["ahead", "emu", "kiwi"]);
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
    let at = |now: i64| vec![samples_at(now, "new", 30, &[180, 180], 20 * SEC), samples_at(now, "a", 90, &[180; 24], 20 * SEC), samples_at(now, "b", 90, &[180; 24], 20 * SEC)];
    let (state, health, changes) = step(&at(NOW), &State::new(), NOW);
    let n = health.iter().find(|h| h.host == "new").unwrap();
    assert_eq!((n.status.as_str(), n.baseline_per_hour, n.rate_per_hour), ("ok", None, 60.0));
    assert!(changes.is_empty(), "{changes:?}");
    let (state, found) = passes(&state, 5, 120, &at);
    assert!(found.is_empty(), "{found:?}");
    assert_eq!(state["new"].turning_since_ms, 0, "with no baseline it is never counted as under it");
    // It still counts as missing once its samples stop, and with no baseline it is ok again after reporting for 10 minutes.
    let later = NOW + 125 * MIN_MS;
    let (gone, health, changes) = step(&[samples_at(later, "new", 0, &[180, 180], 6 * MIN_MS)], &state, later);
    assert_eq!(health[0].status, "missing");
    assert_eq!(changes[0].change, Change::Missing);
    let (_, found) = passes(&gone, 130, 150, &|now| vec![samples_at(now, "new", 3, &[180, 180], 20 * SEC)]);
    assert_eq!(found.iter().map(|(m, c)| (*m, c.change)).collect::<Vec<_>>(), [(140, Change::Recovered)]);
}

#[test]
fn degraded_needs_thirty_minutes_under_half_on_every_pass() {
    // 180/h is 90 in the window. 45 is exactly half: not under it, however long it lasts.
    let (state, found) = passes(&State::new(), 0, 90, &|now| one(now, 45).to_vec());
    assert!(found.is_empty() && state["h"].turning_since_ms == 0);
    // 44 is under half. The first pass that sees it only starts the count: no status change, no alert.
    let (state, health, changes) = step(&one(NOW, 44), &State::new(), NOW);
    assert_eq!((health[0].status.as_str(), health[0].since_ms, changes.len()), ("ok", None, 0));
    assert_eq!((state["h"].turning_since_ms, state["h"].turning_seen_ms), (NOW, NOW));
    // 25 minutes of it is still ok. At 30 minutes it is degraded, and the episode starts then.
    let (state, found) = passes(&state, 5, 25, &|now| one(now, 44).to_vec());
    assert!(found.is_empty());
    assert_eq!((state["h"].status.as_str(), state["h"].turning_since_ms), ("ok", NOW));
    let t30 = NOW + 30 * MIN_MS;
    let (deg, health, changes) = step(&one(t30, 44), &state, t30);
    assert_eq!((health[0].status.as_str(), health[0].since_ms, health[0].baseline_per_hour), ("degraded", Some(t30), Some(180.0)));
    assert_eq!(changes.iter().map(|c| c.change).collect::<Vec<_>>(), [Change::Degraded]);
    assert_eq!(deg["h"], HostState { status: "degraded".into(), since_ms: t30, baseline: Some(180.0), turning_since_ms: 0, turning_seen_ms: 0, missing_alerted: false, alerted_peer: None });

    // One pass at half or over in the middle starts the count again: 20 minutes under, one pass at 50%, 25 more under.
    let dip = |now: i64| one(now, if now == NOW + 20 * MIN_MS { 45 } else { 44 }).to_vec();
    let (state, found) = passes(&State::new(), 0, 50, &dip);
    assert!(found.is_empty(), "{found:?}");
    assert_eq!(state["h"].turning_since_ms, NOW + 25 * MIN_MS);
    let (_, found) = passes(&state, 55, 55, &dip);
    assert_eq!(found.iter().map(|(m, c)| (*m, c.change)).collect::<Vec<_>>(), [(55, Change::Degraded)]);

    // A pass in which the host is missing also ends the count (it is then an episode of its own).
    // A break of more than 10 minutes between passes (the server was down) is not 30 continuous minutes.
    let (state, _) = passes(&State::new(), 0, 20, &|now| one(now, 44).to_vec());
    let t31 = NOW + 31 * MIN_MS;
    let (after_gap, health, changes) = step(&one(t31, 44), &state, t31);
    assert_eq!((health[0].status.as_str(), changes.len(), after_gap["h"].turning_since_ms), ("ok", 0, t31), "11 minutes with no pass: the count starts again");
    let t30b = NOW + 30 * MIN_MS;
    let (_, health, _) = step(&one(t30b, 44), &state, t30b);
    assert_eq!(health[0].status, "degraded", "10 minutes with no pass is still one run");
    // The clock stepping back is not a run either, and a state whose times make no sense is not trusted.
    let back = NOW + 10 * MIN_MS;
    let (stepped, health, _) = step(&one(back, 44), &state, back);
    assert_eq!((health[0].status.as_str(), stepped["h"].turning_since_ms), ("ok", back));
    let mut odd = state.clone();
    odd.get_mut("h").unwrap().turning_since_ms = NOW + 365 * 24 * HOUR_MS;
    let t25 = NOW + 25 * MIN_MS;
    let (fixed, health, _) = step(&one(t25, 44), &odd, t25);
    assert_eq!((health[0].status.as_str(), fixed["h"].turning_since_ms), ("ok", t25));
}

#[test]
fn recovery_needs_ten_minutes_at_seven_tenths_of_the_baseline_the_episode_started_with() {
    let deg = degraded_h();
    assert_eq!(deg["h"].baseline, Some(180.0));
    // 60% is not enough, however long.
    let (state, found) = passes(&deg, 5, 120, &|now| one(now, 54).to_vec());
    assert!(found.is_empty(), "{found:?}");
    assert_eq!((state["h"].status.as_str(), state["h"].since_ms, state["h"].turning_since_ms), ("degraded", NOW, 0));
    // 70% (63 in the window) on one pass starts the count; it is ok after 10 minutes of it.
    let (state, found) = passes(&deg, 5, 10, &|now| one(now, 63).to_vec());
    assert!(found.is_empty());
    assert_eq!((state["h"].status.as_str(), state["h"].turning_since_ms), ("degraded", NOW + 5 * MIN_MS));
    let (cleared, found) = passes(&state, 15, 15, &|now| one(now, 63).to_vec());
    assert_eq!(found.len(), 1);
    let (m, c) = &found[0];
    assert_eq!((*m, c.change, c.was.as_str(), c.episode_since_ms), (15, Change::Recovered, "degraded", NOW));
    assert_eq!(cleared["h"], HostState { status: "ok".into(), ..Default::default() });
    // A dip under 70% in between starts the count again.
    let (_, found) = passes(&deg, 5, 40, &|now| one(now, if now == NOW + 10 * MIN_MS { 62 } else { 63 }).to_vec());
    assert_eq!(found.iter().map(|(m, c)| (*m, c.change)).collect::<Vec<_>>(), [(25, Change::Recovered)]);
    // Once ok, 60% is fine: the two limits differ, and it would take 30 minutes under half to open another episode.
    let (_, found) = passes(&cleared, 20, 120, &|now| one(now, 54).to_vec());
    assert!(found.is_empty());
}

#[test]
fn an_episode_is_judged_against_the_baseline_it_started_with() {
    // Its own later hours do not count. Twenty hours on, most of its day is at the slow rate (median 60/h).
    let deg = degraded_h();
    let mut day = vec![60u32; 20];
    day.extend([180u32; 4]);
    let later = NOW + 20 * HOUR_MS;
    let slow_day = |now: i64| vec![HostSamples { host: "h".into(), last_ts_ms: now - 20 * SEC, recent: 30, hourly: day.clone() }];
    let (state, health, changes) = step(&slow_day(later), &deg, later);
    assert_eq!((health[0].status.as_str(), health[0].baseline_per_hour, changes.len()), ("degraded", Some(180.0), 0));
    assert_eq!((state["h"].since_ms, state["h"].turning_since_ms), (NOW, 0));
    // Without the saved episode the same counts pass as normal: the limit the module comment names.
    let (_, found) = passes(&State::new(), 0, 60, &slow_day);
    assert!(found.is_empty());

    // Nor does a slower fleet (review 2230). "a" is at 60/h against 180/h, with two peers at 180/h.
    let fleet = |a: u32, peers: u32| move |now: i64| vec![samples_at(now, "a", a, &[180; 24], 20 * SEC), samples_at(now, "b", peers, &[180; 24], 20 * SEC), samples_at(now, "c", peers, &[180; 24], 20 * SEC)];
    let (deg, found) = passes(&State::new(), -30, 0, &fleet(30, 90));
    assert_eq!(found.iter().map(|(m, c)| (*m, c.health.host.clone(), c.change)).collect::<Vec<_>>(), [(0, "a".to_string(), Change::Degraded)]);
    assert_eq!(deg["a"].baseline, Some(180.0));
    // The peers fall to 80/h. "a" is still at 60/h: 75% of their rate, a third of what it was judged against.
    let (state, found) = passes(&deg, 5, 120, &fleet(30, 40));
    assert!(found.iter().all(|(_, c)| c.health.host != "a"), "it has not improved, so it has not recovered: {found:?}");
    assert_eq!((state["a"].status.as_str(), state["a"].baseline, state["a"].since_ms), ("degraded", Some(180.0), NOW));
    // It recovers when it is itself back at 70% of 180/h, whatever the peers do.
    let (_, found) = passes(&state, 125, 140, &fleet(63, 40));
    assert_eq!(found.iter().filter(|(_, c)| c.health.host == "a").map(|(m, c)| (*m, c.change)).collect::<Vec<_>>(), [(135, Change::Recovered)]);
}

#[test]
fn the_baseline_is_capped_by_what_the_other_hosts_manage_now() {
    // The collector slowed for everyone: 240/h through the day, 100/h now. Nobody is degraded, however long.
    let all = |r: u32| move |now: i64| vec![samples_at(now, "a", r, &[240; 24], 20 * SEC), samples_at(now, "b", r, &[240; 24], 20 * SEC), samples_at(now, "c", r, &[240; 24], 20 * SEC)];
    let (_, health, _) = step(&all(50)(NOW), &State::new(), NOW);
    assert!(health.iter().all(|h| h.status == "ok" && h.baseline_per_hour == Some(100.0)), "{health:?}");
    let (_, found) = passes(&State::new(), 0, 120, &all(50));
    assert!(found.is_empty(), "{found:?}");
    // One host at a third of the others is degraded against their rate (the 2026-12-12 maxq case: 48/h against 145/h).
    let one_slow = |now: i64| { let mut s = all(72)(now); s[0].recent = 24; s };
    let (_, health, _) = step(&one_slow(NOW), &State::new(), NOW);
    assert_eq!((health[0].rate_per_hour, health[0].baseline_per_hour), (48.0, Some(144.0)));
    let (state, found) = passes(&State::new(), 0, 30, &one_slow);
    assert_eq!(found.iter().map(|(m, c)| (*m, c.health.host.clone(), c.change)).collect::<Vec<_>>(), [(30, "a".to_string(), Change::Degraded)]);
    assert_eq!((state["a"].baseline, state["b"].status.as_str()), (Some(144.0), "ok"));
    // A host that is always slower than the rest is judged by its own history, not theirs.
    let slow = |now: i64| vec![samples_at(now, "slow", 30, &[60; 24], 50 * SEC), samples_at(now, "b", 90, &[180; 24], 20 * SEC), samples_at(now, "c", 90, &[180; 24], 20 * SEC)];
    let (_, health, _) = step(&slow(NOW), &State::new(), NOW);
    assert_eq!((health[0].status.as_str(), health[0].baseline_per_hour), ("ok", Some(60.0)));
    assert!(passes(&State::new(), 0, 60, &slow).1.is_empty());
    // A missing host is left out of the others' rate, and with one other left there is no cap.
    let s = vec![samples("a", 30, &[180; 24], 20 * SEC), samples("b", 0, &[180; 24], 9 * MIN_MS), samples("c", 20, &[180; 24], 20 * SEC)];
    let (_, health, _) = step(&s, &State::new(), NOW);
    assert_eq!((health[0].baseline_per_hour, status_of(&health, "b")), (Some(180.0), "missing".into()));
}

#[test]
fn missing_then_reporting_then_ok_is_one_episode_with_one_alert_and_one_note() {
    let at = |now: i64, recent: u32, ago: i64| [samples_at(now, "h", recent, &[180; 24], ago)];
    // Five minutes exactly is not yet missing. A millisecond more is, at once: the five minutes are its own wait.
    let (ok, health, changes) = step(&at(NOW, 75, 5 * MIN_MS), &State::new(), NOW);
    assert_eq!((health[0].status.as_str(), changes.len()), ("ok", 0));
    let (gone, health, changes) = step(&at(NOW, 74, 5 * MIN_MS + 1), &ok, NOW);
    assert_eq!((health[0].status.as_str(), changes.len()), ("missing", 1));
    assert_eq!(changes[0].change, Change::Missing);
    assert!(gone["h"].missing_alerted);
    assert_eq!(gone["h"].baseline, Some(180.0));
    // Still missing a minute later: nothing more.
    let (gone2, _, changes) = step(&at(NOW + MIN_MS, 70, 6 * MIN_MS), &gone, NOW + MIN_MS);
    assert!(changes.is_empty());
    // It reports again, but its 30 minutes are thin: degraded, in the same episode, with no message.
    let t20 = NOW + 20 * MIN_MS;
    let (back, health, changes) = step(&at(t20, 9, 10 * SEC), &gone2, t20);
    assert_eq!((health[0].status.as_str(), health[0].since_ms, changes.len()), ("degraded", Some(NOW), 0));
    // It drops out again inside the episode: no second "missing" alert.
    let t26 = NOW + 26 * MIN_MS;
    let (again, health, changes) = step(&at(t26, 9, 6 * MIN_MS), &back, t26);
    assert_eq!((health[0].status.as_str(), changes.len()), ("missing", 0));
    // Back at full rate. The first such pass is not yet ok: it shows as degraded, and a pass that finds it missing
    // again throws the count away.
    let t70 = NOW + 70 * MIN_MS;
    let (up, health, changes) = step(&at(t70, 90, 10 * SEC), &again, t70);
    assert_eq!((health[0].status.as_str(), changes.len(), up["h"].turning_since_ms), ("degraded", 0, t70));
    let t75 = NOW + 75 * MIN_MS;
    let (flap, health, changes) = step(&at(t75, 80, 5 * MIN_MS + 1), &up, t75);
    assert_eq!((health[0].status.as_str(), changes.len(), flap["h"].turning_since_ms), ("missing", 0, 0));
    // Ten minutes of it: one note, which says how long and what it was.
    let (done, found) = passes(&flap, 80, 90, &|now| at(now, 90, 10 * SEC).to_vec());
    assert_eq!(found.len(), 1, "{found:?}");
    let (m, c) = &found[0];
    assert_eq!((*m, c.change, c.was.as_str(), c.episode_since_ms), (90, Change::Recovered, "missing", NOW));
    assert_eq!(done["h"], HostState { status: "ok".into(), ..Default::default() });
}

#[test]
fn a_degraded_host_that_goes_missing_gets_one_more_alert() {
    let deg = degraded_h();
    let t10 = NOW + 10 * MIN_MS;
    let (gone, health, changes) = step(&[samples_at(t10, "h", 20, &[180; 24], 7 * MIN_MS)], &deg, t10);
    assert_eq!((health[0].status.as_str(), changes.len()), ("missing", 1));
    assert_eq!((changes[0].change, changes[0].was.as_str()), (Change::Missing, "degraded"));
    assert_eq!(gone["h"].since_ms, NOW, "the episode keeps its start");
    let t11 = NOW + 11 * MIN_MS;
    let (_, _, changes) = step(&[samples_at(t11, "h", 10, &[180; 24], 8 * MIN_MS)], &gone, t11);
    assert!(changes.is_empty());
}

#[test]
fn a_host_that_left_the_db_is_dropped_from_the_state() {
    let (gone, _, _) = step(&[samples("h", 0, &[180; 24], 9 * MIN_MS), samples("k", 90, &[180; 24], 20 * SEC)], &State::new(), NOW);
    assert_eq!(gone["h"].status, "missing");
    let later = NOW + 25 * HOUR_MS;
    let (state, health, changes) = step(&[samples_at(later, "k", 90, &[180; 24], 20 * SEC)], &gone, later);
    assert!(!state.contains_key("h") && health.len() == 1 && changes.is_empty());
}

#[test]
fn a_saved_value_that_is_not_this_form_is_logged_once_and_replaced() {
    // No earlier form of this value was ever deployed, so none is converted. Whatever is not this form is dropped.
    // Nor is a value read in part (review 2246): every field must be there, and no other.
    const HOST: &str = r#"{"status":"degraded","since_ms":5,"baseline":180.0,"turning_since_ms":0,"turning_seen_ms":0,"missing_alerted":false,"alerted_peer":"claude"}"#;
    const OWED: &str = r#"{"key":"k","peer":"claude","alert":true,"subject":"s","body":"b","created_ms":1,"peer_sent":true,"operator_sent":false}"#;
    let whole = format!(r#"{{"version":1,"hosts":{{"h":{HOST}}},"outbox":[{OWED}]}}"#);
    let read = parse_saved(&whole).expect("the whole form is read");
    assert_eq!(read.hosts["h"], HostState { status: "degraded".into(), since_ms: 5, baseline: Some(180.0), alerted_peer: Some("claude".into()), ..Default::default() });
    assert_eq!((read.outbox.len(), read.outbox[0].peer_sent, read.outbox[0].operator_sent), (1, true, false));
    assert_eq!(serde_json::from_str::<serde_json::Value>(&serde_json::to_string(&read).unwrap()).unwrap(), serde_json::from_str::<serde_json::Value>(&whole).unwrap(), "and written back with every field");
    assert!(parse_saved(&whole.replace(r#""baseline":180.0"#, r#""baseline":null"#).replace(r#""alerted_peer":"claude""#, r#""alerted_peer":null"#)).is_ok(), "none is written as null");
    let mut partial: Vec<String> = Vec::new();
    // Each field of the value, of a host and of an owed message taken out in turn; then one unknown field in each.
    for (name, _) in [("version", ()), ("hosts", ()), ("outbox", ())] {
        let mut v: serde_json::Value = serde_json::from_str(&whole).unwrap();
        v.as_object_mut().unwrap().remove(name).unwrap();
        partial.push(v.to_string());
    }
    for name in ["status", "since_ms", "baseline", "turning_since_ms", "turning_seen_ms", "missing_alerted", "alerted_peer"] {
        let mut v: serde_json::Value = serde_json::from_str(&whole).unwrap();
        v["hosts"]["h"].as_object_mut().unwrap().remove(name).unwrap();
        partial.push(v.to_string());
    }
    for name in ["key", "peer", "alert", "subject", "body", "created_ms", "peer_sent", "operator_sent"] {
        let mut v: serde_json::Value = serde_json::from_str(&whole).unwrap();
        v["outbox"][0].as_object_mut().unwrap().remove(name).unwrap();
        partial.push(v.to_string());
    }
    for path in ["/", "/hosts/h", "/outbox/0"] {
        let mut v: serde_json::Value = serde_json::from_str(&whole).unwrap();
        let at = if path == "/" { &mut v } else { v.pointer_mut(path).unwrap() };
        at.as_object_mut().unwrap().insert("extra".into(), serde_json::json!(1));
        partial.push(v.to_string());
    }
    assert_eq!(partial.len(), 3 + 7 + 8 + 3);
    for bad in &partial {
        assert!(parse_saved(bad).is_err(), "{bad}");
    }
    let unreadable = [
        "not json", "", "[]", "7", "null", "{}",
        r#"{"version":1}"#,
        r#"{"version":1,"hosts":{}}"#,
        r#"{"version":1,"outbox":[]}"#,
        r#"{"version":1,"hosts":7,"outbox":[]}"#,
        r#"{"version":1,"hosts":{"h":{"status":"degraded","since_ms":5}},"outbox":[]}"#,
        r#"{"version":2,"hosts":{},"outbox":[]}"#,
        // Forms this branch had before review: the hosts map alone, and hosts with an outbox but no version.
        r#"{"oliver":{"status":"degraded","since_ms":1000,"baseline":180.0,"missing_alerted":false,"alerted_peer":"claude"}}"#,
        r#"{"hosts":{"oliver":{"status":"degraded","since_ms":1000}},"outbox":[]}"#,
        // A whole value with its outbox key lost: the owed message must not vanish without a word.
        partial[2].as_str(),
    ];
    assert!(partial[2].contains("hosts") && !partial[2].contains("outbox"));
    for bad in unreadable {
        assert!(parse_saved(bad).is_err(), "{bad}");
    }
    let good = Saved { hosts: State::from([("h".to_string(), HostState { status: "degraded".into(), since_ms: 5, ..Default::default() })]), ..Default::default() };
    assert_eq!(good.version, SAVED_VERSION);
    assert_eq!(parse_saved(&serde_json::to_string(&good).unwrap()), Ok(good));

    for bad in unreadable {
        let (_d, ws, conn, ext) = test_ws_and_db();
        slow_oliver(&ext);
        assert_eq!(saved_state(&conn), Saved::default(), "no value yet is not an error");
        set_meta(&conn, STATE_KEY, bad).unwrap();
        let warnings = || std::fs::read_to_string(&ws.swarm_log_path).unwrap_or_default().matches("saved cadence state could not be read").count();
        // The page's reading (it reads the clock, so its result is not checked here) uses nothing kept, and neither
        // logs nor writes.
        let _ = health(&ws, &conn);
        assert!(load_saved(&conn).is_err());
        assert_eq!((warnings(), get_meta(&conn, STATE_KEY).as_deref()), (0, Some(bad)));
        // The first pass says so once, starts from nothing and writes this form. The next pass says nothing.
        assert!(evaluate_at(&ws, &conn, &ext, NOW).unwrap().is_empty(), "{bad}");
        assert_eq!(warnings(), 1, "{bad}");
        let s = saved_state(&conn);
        assert_eq!((s.version, s.hosts["oliver"].status.as_str(), s.hosts["oliver"].turning_since_ms, s.outbox.len()), (SAVED_VERSION, "ok", NOW, 0), "{bad}");
        assert!(evaluate_at(&ws, &conn, &ext, NOW + 5 * MIN_MS).unwrap().is_empty());
        assert_eq!(warnings(), 1, "{bad}");
        // The cost: the 30 minutes are counted again from this pass, and the host is then alerted as new.
        for m in [10, 15, 20, 25] {
            assert!(evaluate_at(&ws, &conn, &ext, NOW + m * MIN_MS).unwrap().is_empty());
        }
        assert_eq!(evaluate_at(&ws, &conn, &ext, NOW + 30 * MIN_MS).unwrap().len(), 1);
        assert_eq!((mail_rows(&conn).len(), warnings()), (2, 1));
    }
}

#[test]
fn a_reading_that_changes_nothing_still_replaces_an_unreadable_value() {
    // With no hosts at all the new state equals the empty one; the bad value must still be replaced, or it would be
    // logged on every pass.
    let (_d, ws, conn, ext) = test_ws_and_db();
    set_meta(&conn, STATE_KEY, "not json").unwrap();
    for m in [0, 1, 2] {
        assert!(evaluate_at(&ws, &conn, &ext, NOW + m * MIN_MS).unwrap().is_empty());
    }
    assert_eq!(std::fs::read_to_string(&ws.swarm_log_path).unwrap_or_default().matches("saved cadence state could not be read").count(), 1);
    assert_eq!(saved_state(&conn), Saved::default());
}

#[test]
fn each_alert_marks_only_its_own_hosts_with_its_coordinator() {
    // One pass finds two things: emu, new, goes missing (to the duty steward), and oliver, degraded since earlier and
    // alerted to `first`, goes missing too (to `first`). Run it with each coordinator as `first`, so that in one of
    // the two runs `first` is not the duty steward (review 2238).
    let mut differed = 0;
    for first in ["agy", "claude"] {
        let (_d, ws, conn, ext) = test_ws_and_db();
        steady(&ext, &["local", "kiwi"], NOW);
        steady(&ext, &["emu", "oliver"], NOW - 10 * MIN_MS);
        let before = Saved { hosts: State::from([("oliver".to_string(), HostState { status: "degraded".into(), since_ms: NOW - HOUR_MS, baseline: Some(180.0), alerted_peer: Some(first.to_string()), ..Default::default() })]), ..Default::default() };
        set_meta(&conn, STATE_KEY, &serde_json::to_string(&before).unwrap()).unwrap();
        let changes = evaluate_at(&ws, &conn, &ext, NOW).unwrap();
        assert_eq!(changes.iter().map(|c| (c.health.host.as_str(), c.change, c.was.as_str())).collect::<Vec<_>>(), [("emu", Change::Missing, "ok"), ("oliver", Change::Missing, "degraded")]);
        let rows = mail_rows(&conn);
        let to_peers: Vec<(String, String)> = rows.iter().filter(|r| r.0 == "watchdog").map(|r| (r.1.clone(), r.4.clone())).collect();
        let s = saved_state(&conn);
        let steward = s.hosts["emu"].alerted_peer.clone().expect("emu's alert went to someone");
        assert_eq!(s.hosts["oliver"].alerted_peer.as_deref(), Some(first), "oliver stays with the coordinator that got its first alert");
        if steward == first {
            // Same coordinator: one message about both.
            assert_eq!(to_peers, [(first.to_string(), "GPU telemetry missing: emu, maxq".to_string())]);
            assert_eq!(rows.len(), 2);
        } else {
            differed += 1;
            // Two coordinators: each gets a message about its own host only, and so does the operator in each thread.
            let mut want = vec![(steward.clone(), "GPU telemetry missing: emu".to_string()), (first.to_string(), "GPU telemetry missing: maxq".to_string())];
            want.sort();
            let mut got = to_peers.clone();
            got.sort();
            assert_eq!(got, want);
            assert_eq!(rows.len(), 4, "{rows:?}");
            for (peer, host, other) in [(steward.as_str(), "- emu: missing.", "maxq"), (first, "- maxq (oliver in the telemetry DB): missing.", "emu:")] {
                let bodies: Vec<String> = { let mut st = conn.prepare("SELECT body FROM messages WHERE to_peer = ?1 OR from_peer = ?1").unwrap(); st.query_map([peer], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect() };
                assert_eq!(bodies.len(), 2);
                assert!(bodies.iter().all(|b| b.contains(host) && !b.contains(other)), "{peer}: {bodies:?}");
            }
        }
        // Both come back. Each note goes where that host's alert went.
        for h in ["local", "kiwi", "emu", "oliver"] {
            fill(&ext, h, NOW, NOW + 60 * MIN_MS, 20, 1);
        }
        for m in [35, 40, 45, 50] {
            evaluate_at(&ws, &conn, &ext, NOW + m * MIN_MS).unwrap();
        }
        let notes: Vec<(String, String)> = mail_rows(&conn).into_iter().filter(|r| r.0 == "watchdog" && r.2 == "status").map(|r| (r.1, r.4)).collect();
        let mut want = if steward == first { vec![(first.to_string(), "GPU telemetry recovered: emu, maxq".to_string())] } else { vec![(steward.clone(), "GPU telemetry recovered: emu".to_string()), (first.to_string(), "GPU telemetry recovered: maxq".to_string())] };
        want.sort();
        let mut got = notes;
        got.sort();
        assert_eq!(got, want);
    }
    assert_eq!(differed, 1, "one of the two runs had two coordinators");
}

/// The three-host fixture of the 2026-12-12 case: "oliver" (maxq) slows to one sample every 75 s from 40 minutes
/// before NOW until 40 minutes after it, then is back at full rate. The others are steady throughout.
fn slow_oliver(ext: &Path) {
    steady(ext, &["local", "kiwi"], NOW + 100 * MIN_MS);
    steady(ext, &["oliver"], NOW - 40 * MIN_MS);
    fill(ext, "oliver", NOW - 40 * MIN_MS, NOW + 40 * MIN_MS, 75, 1);
    fill(ext, "oliver", NOW + 40 * MIN_MS, NOW + 100 * MIN_MS, 20, 1);
}

#[test]
fn degrade_alerts_once_then_recovery_sends_one_note() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    slow_oliver(&ext);
    let pass = |m: i64| evaluate_at(&ws, &conn, &ext, NOW + m * MIN_MS).unwrap();

    // Under half from the first pass, but nothing is said for 30 minutes.
    for m in [0, 5, 10, 15, 20, 25] {
        assert!(pass(m).is_empty(), "minute {m}");
        assert_eq!(status_of(&health(&ws, &conn), "oliver"), "ok");
    }
    assert!(mail_rows(&conn).is_empty());
    assert_eq!(saved_state(&conn).hosts["oliver"].turning_since_ms, NOW);
    let changes = pass(30);
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!((changes[0].change, changes[0].health.host.as_str()), (Change::Degraded, "oliver"));
    assert_eq!((changes[0].health.rate_per_hour, changes[0].health.baseline_per_hour), (48.0, Some(180.0)));
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2, "{rows:?}");
    // The duty steward is whichever coordinator the scheduler picks; the operator's copy goes through the same one.
    let steward = rows[0].1.clone();
    assert!(ws.config.peers.contains_key(&steward), "{steward}");
    assert_eq!(rows[0], ("watchdog".into(), steward.clone(), "alert".into(), "high".into(), "GPU telemetry degraded: maxq".into()));
    assert_eq!(rows[1], (steward.clone(), "operator".into(), "chat".into(), "high".into(), "[GPU telemetry — automated] GPU telemetry degraded: maxq".into()));
    let body: String = conn.query_row("SELECT body FROM messages WHERE to_peer = 'operator'", [], |r| r.get(0)).unwrap();
    assert!(body.contains("maxq (oliver in the telemetry DB): degraded. 48 samples/h over the last 30 min, against a usual 180/h (27%), and under 50% of it for 30 min."), "{body}");
    assert!(body.contains(&format!("{steward} did not write it")), "{body}");
    // An operator copy is a chat message: it never makes a decision card.
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM operator_asks", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    assert_eq!(status_of(&health(&ws, &conn), "oliver"), "degraded");
    let s = saved_state(&conn);
    assert_eq!((s.hosts["oliver"].since_ms, s.hosts["oliver"].alerted_peer.clone(), s.outbox.len()), (NOW + 30 * MIN_MS, Some(steward.clone()), 0));

    // The next passes, and a restarted server (the state is in the database), send nothing more.
    for m in [31, 35, 40] {
        assert!(pass(m).is_empty());
    }
    let conn2 = crate::db::open_db(&ws.db_path).unwrap();
    assert!(evaluate_at(&ws, &conn2, &ext, NOW + 41 * MIN_MS).unwrap().is_empty());
    assert_eq!(mail_rows(&conn).len(), 2);

    // It is back at full rate from minute 40. Its 30 minutes reach 70% just before minute 58, and it has to hold
    // that for 10 minutes: one note at minute 70, quiet, to the coordinator that got the alert (whoever is duty
    // steward by then), so the operator reads both in one thread.
    for m in [45, 50, 55, 60, 65] {
        assert!(pass(m).is_empty(), "minute {m}");
    }
    assert_eq!(saved_state(&conn).hosts["oliver"].turning_since_ms, NOW + 60 * MIN_MS);
    let changes = pass(70);
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!((changes[0].change, changes[0].was.as_str()), (Change::Recovered, "degraded"));
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(rows[2], ("watchdog".into(), steward.clone(), "status".into(), "normal".into(), "GPU telemetry recovered: maxq".into()));
    assert_eq!(rows[3], (steward, "operator".into(), "chat".into(), "normal".into(), "[GPU telemetry — automated] GPU telemetry recovered: maxq".into()));
    let body: String = conn.query_row("SELECT body FROM messages WHERE id = (SELECT MAX(id) FROM messages)", [], |r| r.get(0)).unwrap();
    assert!(body.contains("maxq (oliver in the telemetry DB): recovered. 180 samples/h over the last 30 min, against a usual 180/h, after 40 min degraded."), "{body}");
    assert!(pass(71).is_empty());
    assert_eq!(saved_state(&conn).hosts["oliver"], HostState { status: "ok".into(), ..Default::default() });
    assert_eq!(mail_rows(&conn).len(), 4);
}

#[test]
fn a_copy_that_fails_is_sent_again_and_a_copy_that_arrived_is_never_repeated() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    slow_oliver(&ext);
    for m in [0, 5, 10, 15, 20, 25] {
        evaluate_at(&ws, &conn, &ext, NOW + m * MIN_MS).unwrap();
    }
    // At minute 30 the alert is due. The operator's copy fails; the coordinator's is sent.
    let mut tried: Vec<String> = Vec::new();
    let mut flaky = |c: &Outgoing| {
        tried.push(c.to.clone());
        if c.to == "operator" { anyhow::bail!("database is locked") } else { send_copy(&ws, &conn, c) }
    };
    let changes = evaluate_with(&ws, &conn, &ext, NOW + 30 * MIN_MS, &mut flaky).unwrap();
    assert_eq!(changes.len(), 1);
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 1, "{rows:?}");
    let steward = rows[0].1.clone();
    assert_eq!(tried, [steward.clone(), "operator".to_string()]);
    // The episode is open and the unsent copy is owed, both saved.
    let s = saved_state(&conn);
    assert_eq!(s.hosts["oliver"].status, "degraded");
    assert_eq!(s.outbox.len(), 1);
    assert_eq!((s.outbox[0].peer_sent, s.outbox[0].operator_sent, s.outbox[0].alert, s.outbox[0].peer.clone()), (true, false, true, steward.clone()));
    // The next pass finds no change, and still fails: only the operator's copy is tried, and nothing is repeated.
    tried.clear();
    let mut flaky = |c: &Outgoing| { tried.push(c.to.clone()); anyhow::bail!("database is locked") };
    assert!(evaluate_with(&ws, &conn, &ext, NOW + 31 * MIN_MS, &mut flaky).unwrap().is_empty());
    assert_eq!(tried, ["operator".to_string()]);
    assert_eq!((mail_rows(&conn).len(), saved_state(&conn).outbox.len()), (1, 1));
    // The pass after that gets through, after a restart: the operator's copy arrives once, and nothing is owed.
    let conn2 = crate::db::open_db(&ws.db_path).unwrap();
    assert!(evaluate_at(&ws, &conn2, &ext, NOW + 32 * MIN_MS).unwrap().is_empty());
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[1], (steward.clone(), "operator".into(), "chat".into(), "high".into(), "[GPU telemetry — automated] GPU telemetry degraded: maxq".into()));
    assert!(saved_state(&conn).outbox.is_empty());

    // The other way round: both copies arrived, but the note of that was lost (the save after sending failed). The
    // owed message is still in the saved state, so the next pass sends both again, under the same ids: no new rows.
    let mut lost = saved_state(&conn);
    let key = format!("{}-alert-{steward}", NOW + 30 * MIN_MS);
    let (subject, body): (String, String) = conn.query_row("SELECT subject, body FROM messages WHERE id = 1", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    lost.outbox.push(Owed { key: key.clone(), peer: steward.clone(), alert: true, subject, body, created_ms: NOW + 30 * MIN_MS, peer_sent: false, operator_sent: false });
    set_meta(&conn, STATE_KEY, &serde_json::to_string(&lost).unwrap()).unwrap();
    let ids: Vec<String> = { let mut st = conn.prepare("SELECT client_id FROM messages ORDER BY id").unwrap(); st.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect() };
    assert_eq!(ids, [format!("telemetry-cadence-{key}-peer"), format!("telemetry-cadence-{key}-operator")], "each copy has its own fixed id");
    assert!(evaluate_at(&ws, &conn, &ext, NOW + 33 * MIN_MS).unwrap().is_empty());
    assert_eq!(mail_rows(&conn).len(), 2, "sent again under the same ids: the mail system kept one row each");
    assert!(saved_state(&conn).outbox.is_empty());
}

#[test]
fn a_message_that_cannot_be_sent_for_a_day_is_given_up_and_the_state_still_moves_on() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    steady(&ext, &["local", "kiwi"], NOW + 26 * HOUR_MS);
    steady(&ext, &["emu"], NOW - 10 * MIN_MS);
    let calls = std::cell::Cell::new(0);
    let mut down = |_: &Outgoing| { calls.set(calls.get() + 1); anyhow::bail!("no mail today") };
    // emu is missing. Nothing can be sent, but the episode is recorded, so the alert is not made a second time.
    assert_eq!(evaluate_with(&ws, &conn, &ext, NOW, &mut down).unwrap().len(), 1);
    assert!(evaluate_with(&ws, &conn, &ext, NOW + MIN_MS, &mut down).unwrap().is_empty());
    let s = saved_state(&conn);
    assert_eq!((s.hosts["emu"].status.as_str(), s.outbox.len(), s.outbox[0].peer_sent, s.outbox[0].operator_sent), ("missing", 1, false, false));
    assert!(s.hosts["emu"].alerted_peer.is_some());
    // Exactly a day later it is still tried; a minute after that it is dropped.
    evaluate_with(&ws, &conn, &ext, NOW + 24 * HOUR_MS, &mut down).unwrap();
    assert_eq!(saved_state(&conn).outbox.len(), 1);
    let before = calls.get();
    evaluate_with(&ws, &conn, &ext, NOW + 24 * HOUR_MS + MIN_MS, &mut down).unwrap();
    assert_eq!((saved_state(&conn).outbox.len(), calls.get()), (0, before), "given up: nothing owed and nothing tried");
    assert!(mail_rows(&conn).is_empty());
    assert_eq!(calls.get(), 2 + 2 + 2);
}

#[test]
fn a_missing_host_alerts_once_and_keeps_a_place_on_the_page() {
    let (_d, ws, conn, ext) = test_ws_and_db();
    steady(&ext, &["local", "kiwi"], NOW + 3 * MIN_MS);
    steady(&ext, &["emu"], NOW - 4 * MIN_MS);
    // Four minutes without a sample: not missing yet.
    assert!(evaluate_at(&ws, &conn, &ext, NOW).unwrap().is_empty());
    assert!(mail_rows(&conn).is_empty());
    let changes = evaluate_at(&ws, &conn, &ext, NOW + 2 * MIN_MS).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!((changes[0].change, changes[0].health.host.as_str()), (Change::Missing, "emu"));
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].4, "GPU telemetry missing: emu");
    let body: String = conn.query_row("SELECT body FROM messages WHERE id = 1", [], |r| r.get(0)).unwrap();
    assert!(body.contains("- emu: missing. No GPU sample for 6 min (last at "), "{body}");
    assert!(!body.contains("collector"), "one host of three: the collector is not blamed. {body}");
    assert!(evaluate_at(&ws, &conn, &ext, NOW + 3 * MIN_MS).unwrap().is_empty());
    assert_eq!(mail_rows(&conn).len(), 2);

    // The page. Only raptor ("local" in the DB) has a CPU and memory row. emu has stopped, and kiwi here sends GPU
    // samples only: each still gets an entry, with its status and no numbers, so neither is dropped (review 2230).
    let reporting = vec![ExternalHostTelemetry {
        host: "raptor".into(), cpu_pct: Some(12.0), ram_available_gib: Some(100.0), ram_total_gib: Some(252.0),
        disks: Vec::new(), updated_ts_ms: NOW, telemetry_status: None, telemetry_cadence: None, host_health_status: None, host_health: None,
    }];
    let hosts = annotate(&ws, reporting, &health(&ws, &conn));
    let v = serde_json::to_value(&hosts).unwrap();
    assert_eq!(v.as_array().unwrap().iter().map(|h| h["host"].as_str().unwrap()).collect::<Vec<_>>(), ["emu", "kiwi", "raptor"]);
    assert_eq!(v[0]["telemetry_status"], "missing");
    assert_eq!(v[0]["cpu_pct"], serde_json::Value::Null);
    assert_eq!(v[0]["telemetry_cadence"]["last_sample_ts_ms"], NOW - 4 * MIN_MS - 20 * SEC);
    assert_eq!(v[0]["updated_ts_ms"], NOW - 4 * MIN_MS - 20 * SEC);
    assert_eq!(v[0]["telemetry_cadence"]["window_mins"], 30);
    assert!(v[0]["telemetry_cadence"]["since"].as_str().unwrap().ends_with('Z'));
    assert_eq!((&v[1]["telemetry_status"], &v[1]["cpu_pct"], &v[1]["telemetry_cadence"]["rate_per_hour"]), (&serde_json::json!("ok"), &serde_json::Value::Null, &serde_json::json!(180.0)));
    assert_eq!(v[2]["telemetry_status"], "ok");
    assert_eq!(v[2]["cpu_pct"], 12.0);
    assert_eq!(v[2]["telemetry_cadence"]["rate_per_hour"], 180.0);
    assert_eq!(v[2]["telemetry_cadence"]["baseline_per_hour"], 180.0);
    assert!(v[2]["telemetry_cadence"].get("since").is_none());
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
    let plain = ExternalHostTelemetry { host: "raptor".into(), cpu_pct: None, ram_available_gib: None, ram_total_gib: None, disks: Vec::new(), updated_ts_ms: 1, telemetry_status: None, telemetry_cadence: None, host_health_status: None, host_health: None };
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
