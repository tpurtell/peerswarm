//! Tests for the host health probe (#677): each signal from fixtures, the benchmark and its baseline, episodes and
//! their messages, the GPU lock, and the probe script run end to end through a fake `ssh`.

use super::*;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use tempfile::tempdir;

const NOW: i64 = 1_797_000_000_000;
const BOOT: &str = "245b19ea-6647-47ee-9f31-aedae9b37572";

/// What the probe printed on maxq on 2026-12-12, 54 minutes after a reboot (a quant running), with dmesg lines a healthy
/// WSL host prints at boot. One line of shell noise comes first, as a login profile might print.
fn fresh_boot_output() -> String {
    let report = serde_json::json!({
        "v": 1, "uptime_s": 3216.4, "boot_id": BOOT, "kernel": "6.18.58.1-microsoft-standard-WSL2",
        "hung_nvidia_smi": [], "stuck_probe_procs": 0,
        "nvidia_smi": { "ok": true, "ms": 38.0, "util_pct": 81.0, "mem_used_mib": 36914.0, "mem_total_mib": 97887.0 },
        "cuda_init": { "ok": true, "ms": 99.5, "rc": 0, "devices": 1, "inner_ms": 59.3 },
        "dmesg": { "ok": true, "ms": 14.7, "noise": 741, "window_lines": 1323, "window_s": 3900, "lines": [
            "[    0.279141] 9p: Installing v9fs 9p2000 file system support",
            "[    0.346684] hv_vmbus: registering driver dxgkrnl",
            "[    3.297491] misc dxg: dxgk: dxgkio_is_feature_enabled: Ioctl failed: -22"
        ] }
    });
    format!("Welcome to maxq\n{report}\n")
}

fn fresh_boot() -> Report {
    match parse_output(Some(0), fresh_boot_output().as_bytes(), b"") {
        Outcome::Report(r) => r,
        other => panic!("not a report: {other:?}"),
    }
}

/// A host with a fresh-boot baseline: nvidia-smi 55 ms, CUDA init 50 ms, sync 40 µs, copies 1200 and 25 GB/s.
fn with_baseline() -> HostState {
    HostState {
        boot_id: Some(BOOT.into()),
        baseline: Baseline {
            nvidia_smi_ms: vec![54.0, 55.0, 57.0],
            cuda_init_ms: vec![50.0, 50.0, 54.0],
            sync_us: vec![40.0],
            dtod_gbps: vec![1200.0],
            htod_gbps: vec![25.0],
        },
        ..HostState::default()
    }
}

fn texts(f: &[Finding]) -> Vec<String> {
    f.iter().map(|f| format!("{}: {}", f.signal, f.text)).collect()
}

fn lines(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

#[test]
fn dmesg_noise_never_counts_and_hang_lines_do() {
    let up = 80_000.0;
    let l = lines(&[
        // Healthy-host noise, seen on the 2026-12-12 fresh boot.
        "[79990.100000] misc dxg: dxgk: dxgkio_escape: Ioctl failed: -22",
        "[    3.776470] misc dxg: dxgk: dxgkio_query_adapter_info: Ioctl failed: -2",
        "[79991.000000] misc dxg: dxgk: dxgkio_is_feature_enabled: Ioctl failed: -22",
        "[79992.000000] CIFS: VFS: cifs_mount failed w/return code = -13",
        "[79993.000000] 9p: Installing v9fs 9p2000 file system support",
        "[79994.000000] hv_vmbus: registering driver dxgkrnl",
        // A noise line never counts, even if a hang word is in it.
        "[79995.000000] misc dxg: dxgk: dxgkio_escape: Ioctl failed: -22 (timeout)",
        // Hang signatures in the last hour.
        "[79000.000000] misc dxg: dxgk: dxgvmb_send_sync_msg: wait_for_completion failed: fffffe00",
        "[79500.500000] INFO: task nvidia-smi:4242 blocked for more than 120 seconds.",
        "[79600.000000] rcu: INFO: rcu_preempt detected stalls on CPUs/tasks:",
        "[79700.000000] watchdog: BUG: soft lockup - CPU#3 stuck for 22s! [python3:991]",
        "[79800.000000] misc dxg: dxgk: dxgvmb_send_sync_msg: wait for completion timed out",
        "[79900.000000] NVRM: Xid (PCI:0000:01:00): 79, GPU has fallen off the bus.",
        // Older than an hour, or no timestamp: not counted.
        "[76000.000000] misc dxg: dxgk: dxgvmb_send_sync_msg: wait_for_completion failed: fffffe00",
        "wait_for_completion failed with no timestamp",
    ]);
    let hang = hang_lines(&l, up);
    assert_eq!(hang.len(), 6, "{hang:#?}");
    assert!(hang[0].contains("[79000.000000]") && hang[5].contains("Xid"));
    assert!(hang_lines(&l[..7], up).is_empty(), "noise alone is nothing");
}

#[test]
fn a_fresh_boot_is_clean_and_sets_the_baseline() {
    let r = fresh_boot();
    assert_eq!(r.dmesg.as_ref().unwrap().noise, 741);
    let outcome = Outcome::Report(r.clone());
    let (st, change) = step("maxq", &HostState::default(), &outcome, NOW);
    assert!(change.is_none());
    assert!(st.findings.is_empty(), "{:?}", texts(&st.findings));
    assert_eq!((st.status.as_str(), st.good_streak, st.bad_streak), ("ok", 1, 0));
    let m = st.metrics.clone().unwrap();
    assert_eq!((m.nvidia_smi_ms, m.cuda_init_ms, m.hang_lines_1h, m.dmesg_noise), (Some(38.0), Some(59.3), 0, 741));
    // CUDA init is judged by the time the child measured (dlopen + cuInit), not the child's start-up.
    assert_eq!((st.baseline.nvidia_smi_ms.clone(), st.baseline.cuda_init_ms.clone()), (vec![38.0], vec![59.3]));
    // Later in the boot, clean probes no longer add to the baseline.
    let late = Outcome::Report(Report { uptime_s: 7.0 * 3600.0, ..r });
    let (st2, _) = step("maxq", &st, &late, NOW + 5 * MIN_MS);
    assert_eq!(st2.baseline, st.baseline);
    // At most BASELINE_KEEP values are kept, the newest.
    let mut b = Vec::new();
    for i in 0..20 {
        keep_last(&mut b, Some(i as f64 + 1.0));
    }
    assert_eq!(b, (9..=20).map(|x| x as f64).collect::<Vec<_>>());
}

fn nvsmi(ok: bool, ms: f64, timed_out: bool, error: Option<&str>) -> StepResult {
    StepResult { ok, ms: Some(ms), timed_out, error: error.map(String::from), util_pct: Some(5.0), mem_used_mib: Some(600.0), ..StepResult::default() }
}

#[test]
fn nvidia_smi_and_cuda_init_time_limits() {
    let base = with_baseline();
    let probe = |nv: StepResult, cu: StepResult| {
        let r = Report { nvidia_smi: Some(nv), cuda_init: Some(cu), ..fresh_boot() };
        texts(&assess(&base, &Outcome::Report(r), NOW).0)
    };
    let cu_ok = StepResult { ok: true, ms: Some(100.0), inner_ms: Some(52.0), ..StepResult::default() };
    // Fast enough: limit = max(8 x 55 ms, 1500 ms) = 1500 ms for nvidia-smi, max(8 x 50, 2000) = 2000 ms for CUDA init.
    assert!(probe(nvsmi(true, 1400.0, false, None), cu_ok.clone()).is_empty());
    let slow = probe(nvsmi(true, 1600.0, false, None), cu_ok.clone());
    assert_eq!(slow, ["nvidia_smi: nvidia-smi took 1600 ms against a fresh-boot 55 ms (29x); the limit is 1500 ms"]);
    let hung = probe(nvsmi(false, 20004.0, true, Some("no answer in 20 s")), cu_ok.clone());
    assert_eq!(hung, ["nvidia_smi: nvidia-smi did not answer in 20.0 s"]);
    let failed = probe(nvsmi(false, 80.0, false, Some("NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver")), cu_ok.clone());
    assert!(failed[0].starts_with("nvidia_smi: nvidia-smi failed: NVIDIA-SMI has failed"), "{failed:?}");
    let cu_slow = StepResult { ok: true, ms: Some(2600.0), inner_ms: Some(2500.0), ..StepResult::default() };
    assert_eq!(probe(nvsmi(true, 40.0, false, None), cu_slow), ["cuda_init: CUDA init took 2500 ms against a fresh-boot 50 ms (50x); the limit is 2000 ms"]);
    let cu_hung = StepResult { ok: false, ms: Some(20001.0), timed_out: true, ..StepResult::default() };
    assert_eq!(probe(nvsmi(true, 40.0, false, None), cu_hung), ["cuda_init: CUDA init did not answer in 20.0 s"]);
    // With a larger baseline the limit is 8 times it: 400 ms -> 3200 ms.
    let mut big = with_baseline();
    big.baseline.nvidia_smi_ms = vec![400.0];
    let r = Report { nvidia_smi: Some(nvsmi(true, 3000.0, false, None)), ..fresh_boot() };
    assert!(assess(&big, &Outcome::Report(r), NOW).0.is_empty());
    // No baseline yet: the floors only.
    let r = Report { nvidia_smi: Some(nvsmi(true, 1499.0, false, None)), ..fresh_boot() };
    assert!(assess(&HostState::default(), &Outcome::Report(r), NOW).0.is_empty());
}

#[test]
fn stuck_nvidia_smi_and_stuck_earlier_probes() {
    let r = Report { hung_nvidia_smi: vec![42.0, 12.5], ..fresh_boot() };
    assert_eq!(texts(&assess(&with_baseline(), &Outcome::Report(r), NOW).0), ["stuck: 2 nvidia-smi process(es) stuck in D state, the oldest for 42 s"]);
    // Earlier probes still stuck: the script makes no new GPU call and skips both steps. One finding, not three.
    let skipped = StepResult { skipped: Some("1 process(es) from earlier probes are still stuck".into()), ..StepResult::default() };
    let r = Report { stuck_probe_procs: 1, nvidia_smi: Some(skipped.clone()), cuda_init: Some(skipped), ..fresh_boot() };
    assert_eq!(texts(&assess(&with_baseline(), &Outcome::Report(r), NOW).0), ["stuck: 1 process(es) from earlier probes are still stuck, so no new GPU call was made"]);
}

#[test]
fn dmesg_is_context_and_never_evidence() {
    // TJ 2026-12-12: dxg wait_for_completion lines show up on a healthy maxq whenever builds run there. A probe
    // whose GPU signals are fine is clean, whatever dmesg says; the lines are counted and kept as context.
    let mut r = fresh_boot();
    for i in 0..5 {
        r.dmesg.as_mut().unwrap().lines.push(format!("[ {}.000000] misc dxg: dxgk: dxgvmb_send_sync_msg: wait_for_completion failed: fffffe00", 3100 + i));
    }
    let (f, m, _, _) = assess(&with_baseline(), &Outcome::Report(r.clone()), NOW);
    assert!(f.is_empty(), "{:?}", texts(&f));
    let m = m.unwrap();
    assert_eq!(m.hang_lines_1h, 5);
    assert_eq!(m.hang_latest.len(), 3, "the latest three");
    assert!(m.hang_latest[2].starts_with("[ 3104.000000]"));
    // Probe after probe with hang lines: never degraded, never an alert.
    let mut st = with_baseline();
    for i in 0..12 {
        let (next, t) = step("maxq", &st, &Outcome::Report(r.clone()), NOW + i * 5 * MIN_MS);
        assert!(t.is_none());
        st = next;
    }
    assert_eq!((st.status.as_str(), st.bad_streak), ("ok", 0));
    // A dmesg that does not answer is context too.
    let r = Report { dmesg: Some(DmesgResult { ok: false, timed_out: true, ..DmesgResult::default() }), ..fresh_boot() };
    let (f, m, _, _) = assess(&with_baseline(), &Outcome::Report(r), NOW);
    assert!(f.is_empty());
    assert_eq!(m.unwrap().unavailable, ["dmesg did not answer in time"]);
    // A restricted dmesg (kernel.dmesg_restrict on a plain SSH account) is unknown: not a finding, and shown as such.
    let r = Report { dmesg: Some(DmesgResult { ok: false, error: Some("dmesg: read kernel buffer failed: Operation not permitted".into()), ..DmesgResult::default() }), ..fresh_boot() };
    let (f, m, _, _) = assess(&with_baseline(), &Outcome::Report(r.clone()), NOW);
    assert!(f.is_empty(), "{:?}", texts(&f));
    assert_eq!(m.unwrap().unavailable, ["dmesg could not be read, so hang lines are not checked: dmesg: read kernel buffer failed: Operation not permitted"]);
    // Such a host is never degraded by it, and the page lists it.
    let mut st = with_baseline();
    for i in 0..4 {
        let (next, t) = step("maxq", &st, &Outcome::Report(r.clone()), NOW + i * 5 * MIN_MS);
        assert!(t.is_none());
        st = next;
    }
    assert_eq!(view(&st, NOW + 15 * MIN_MS).1.metrics.unavailable.len(), 1);
}

#[test]
fn a_failed_probe_fails_closed() {
    let cases: [(Option<i32>, &str, &str, &str); 4] = [
        (Some(255), "", "ssh: connect to host maxq port 22: Connection refused\n", "ssh failed: ssh: connect to host maxq port 22: Connection refused"),
        (Some(124), "", "", "the probe did not finish on the host in 90 s"),
        (Some(1), "Traceback (most recent call last):\n", "SyntaxError: bad\n", "no report (exit 1): SyntaxError: bad"),
        (None, "{not json", "", "no report (exit by signal): no output"),
    ];
    // Only a probe that ran out of time counts as bad (its time limits cover the GPU calls). No connection or no
    // report says nothing about the GPU: unknown.
    for (code, out, err, want) in cases {
        let want = if code == Some(124) { Outcome::Failed(want.into()) } else { Outcome::Unknown(want.into()) };
        assert_eq!(parse_output(code, out.as_bytes(), err.as_bytes()), want);
    }
    // Unknown probes move no streak: they neither start nor end an episode, and are shown.
    let degraded = HostState { status: "degraded".into(), since_ms: NOW - 30 * MIN_MS, good_streak: 2, checked_ms: NOW - 5 * MIN_MS, ..with_baseline() };
    let (st, t) = step("maxq", &degraded, &Outcome::Unknown("ssh failed: no route".into()), NOW);
    assert!(t.is_none());
    assert_eq!((st.status.as_str(), st.good_streak, st.bad_streak, st.checked_ms), ("degraded", 2, 0, NOW - 5 * MIN_MS));
    assert_eq!((st.tried_ms, view(&st, NOW).1.unknown.as_deref()), (NOW, Some("ssh failed: no route")));
    assert!(!probe_due(&st, NOW + 2 * MIN_MS), "an unknown probe is not retried at once");
    let mut ok = with_baseline();
    for i in 0..4 {
        let (next, t) = step("maxq", &ok, &Outcome::Unknown("ssh failed".into()), NOW + i * 5 * MIN_MS);
        assert!(t.is_none());
        ok = next;
    }
    assert_eq!((ok.status.as_str(), ok.bad_streak), ("ok", 0));
    let (st, _) = step("maxq", &with_baseline(), &Outcome::Failed("no answer over SSH in 110 s".into()), NOW);
    assert_eq!(texts(&st.findings), ["probe: the probe failed: no answer over SSH in 110 s"]);
    assert_eq!(st.bad_streak, 1);
    // A failed probe keeps the last numbers it had.
    assert_eq!(st.metrics, None);
}

fn bench(sync_us: f64, dtod: f64, htod: f64) -> StepResult {
    StepResult { ok: true, ms: Some(900.0), inner_ms: Some(850.0), ctx_ms: Some(310.0), sync_us: Some(sync_us), dtod_gbps: Some(dtod), htod_gbps: Some(htod), ..StepResult::default() }
}

#[test]
fn the_benchmark_is_judged_against_the_fresh_boot_baseline_and_sticks() {
    let base = with_baseline();
    let rec = judge_bench(&bench(45.0, 1150.0, 24.0), &base.baseline, NOW, Some(BOOT.into()));
    assert!(rec.bad.is_empty(), "{:?}", rec.bad);
    let rec = judge_bench(&bench(100.0, 500.0, 10.0), &base.baseline, NOW, Some(BOOT.into()));
    assert_eq!(
        rec.bad,
        [
            "sync round trip 100 µs against a fresh-boot 40 µs (2.5x)",
            "device copy 500.0 GB/s against a fresh-boot 1200.0 GB/s (42%)",
            "host-to-device copy 10.0 GB/s against a fresh-boot 25.0 GB/s (40%)",
        ]
    );
    assert_eq!(judge_bench(&StepResult { ok: false, timed_out: true, ms: Some(30000.0), ..StepResult::default() }, &base.baseline, NOW, None).bad, ["the benchmark did not answer in 30.0 s"]);
    assert_eq!(judge_bench(&StepResult { ok: false, error: Some("cuMemAlloc returned 2".into()), ..StepResult::default() }, &base.baseline, NOW, None).bad, ["the benchmark failed: cuMemAlloc returned 2"]);
    // With no baseline nothing is compared, so only a failure counts.
    assert!(judge_bench(&bench(400.0, 1.0, 1.0), &Baseline::default(), NOW, None).bad.is_empty());

    // A slow benchmark is a finding on its probe and on later ones without a benchmark, on the same boot.
    let slow = Outcome::Report(Report { bench: Some(bench(100.0, 1150.0, 24.0)), bench_alive: Some(0), ..fresh_boot() });
    let (st, _) = step("maxq", &base, &slow, NOW);
    assert_eq!(st.bench_ran_ms, NOW);
    assert_eq!(texts(&st.findings), ["bench: benchmark at 14:40Z: sync round trip 100 µs against a fresh-boot 40 µs (2.5x)"]);
    assert_eq!(st.baseline, base.baseline, "a bad probe adds nothing to the baseline");
    assert!(bench_due(&st, NOW + 5 * MIN_MS), "a bad benchmark is tried again on the next probe");
    let (st2, _) = step("maxq", &st, &Outcome::Report(fresh_boot()), NOW + 5 * MIN_MS);
    assert_eq!(st2.findings.len(), 1);
    assert_eq!(st2.bench_ran_ms, NOW);
    // A failed probe keeps it too.
    let (st3, _) = step("maxq", &st, &Outcome::Failed("x".into()), NOW + 5 * MIN_MS);
    assert_eq!(st3.findings.iter().map(|f| f.signal.as_str()).collect::<Vec<_>>(), ["probe", "bench"]);
    // A newer benchmark that passes clears it.
    let good = Outcome::Report(Report { bench: Some(bench(42.0, 1190.0, 25.0)), bench_alive: Some(0), ..fresh_boot() });
    let (st4, _) = step("maxq", &st2, &good, NOW + 10 * MIN_MS);
    assert!(st4.findings.is_empty());
    assert!(!bench_due(&st4, NOW + 30 * MIN_MS) && bench_due(&st4, NOW + 70 * MIN_MS), "hourly once it passes");
    // So does a reboot (a new boot id).
    let rebooted = Outcome::Report(Report { boot_id: Some("new-boot".into()), uptime_s: 120.0, ..fresh_boot() });
    let (st5, _) = step("maxq", &st2, &rebooted, NOW + 10 * MIN_MS);
    assert!(st5.findings.is_empty() && st5.bench.is_none());
    assert!(bench_due(&st5, NOW + 15 * MIN_MS), "a new boot gets a benchmark at once");
    // A benchmark the script skipped (GPU busy) is not a run.
    let skipped = Outcome::Report(Report { bench: Some(StepResult { skipped: Some("GPU busy (81% used, 36914 MiB)".into()), ..StepResult::default() }), ..fresh_boot() });
    let (st6, _) = step("maxq", &HostState::default(), &skipped, NOW);
    assert_eq!((st6.bench_ran_ms, st6.bench.clone()), (0, None));
    // A benchmark process left alive on the host (or a report that does not say) is a finding, and the lease is not
    // given back on that report.
    for alive in [Some(1), None] {
        let o = Outcome::Report(Report { bench: Some(bench(42.0, 1190.0, 25.0)), bench_alive: alive, ..fresh_boot() });
        assert!(!bench_done(&o));
        let f = texts(&assess(&base, &o, NOW).0);
        assert_eq!(f.len(), 1);
        assert!(f[0].starts_with("bench: ") && f[0].ends_with("benchmark process(es) still alive on the host after the benchmark"), "{f:?}");
    }
    assert!(bench_done(&good) && !bench_done(&Outcome::Failed("x".into())));
    // A clean benchmark early in a boot joins the baseline.
    let (st7, _) = step("maxq", &HostState::default(), &good, NOW);
    assert_eq!((st7.baseline.sync_us.clone(), st7.baseline.dtod_gbps.clone(), st7.baseline.htod_gbps.clone()), (vec![42.0], vec![1190.0], vec![25.0]));
}

fn hung() -> Outcome {
    Outcome::Report(Report { nvidia_smi: Some(nvsmi(false, 20004.0, true, None)), ..fresh_boot() })
}

/// Probe every 5 minutes with `at(minute)` and return the state and each change with its minute.
fn probes(prev: &HostState, minutes: &[i64], at: &dyn Fn(i64) -> Outcome) -> (HostState, Vec<(i64, Change)>) {
    let mut st = prev.clone();
    let mut out = Vec::new();
    for &m in minutes {
        let (next, t) = step("maxq", &st, &at(m), NOW + m * MIN_MS);
        if let Some(t) = t {
            out.push((m, t.change));
        }
        st = next;
    }
    (st, out)
}

#[test]
fn an_episode_needs_two_bad_probes_in_a_row_and_three_clean_ones_to_end() {
    let five: Vec<i64> = (0..=60).step_by(5).collect();
    // One bad probe alone is not an episode.
    let (st, ch) = probes(&with_baseline(), &five, &|m| if m == 10 { hung() } else { Outcome::Report(fresh_boot()) });
    assert!(ch.is_empty() && st.status == "ok");
    // Bad at 10, 15, 20, 25; clean from 30. Degraded at 15, once; one clean or two do not end it; the third does.
    let (st, ch) = probes(&with_baseline(), &five, &|m| if (10..=25).contains(&m) { hung() } else { Outcome::Report(fresh_boot()) });
    assert_eq!(ch, [(15, Change::Degraded), (40, Change::Recovered)]);
    assert_eq!(st.status, "ok");
    // A clean probe in the middle of an episode does not end it, and the next bad probe sends nothing new.
    let (_, ch) = probes(&with_baseline(), &five, &|m| if [10, 15, 25, 30].contains(&m) { hung() } else { Outcome::Report(fresh_boot()) });
    assert_eq!(ch, [(15, Change::Degraded), (45, Change::Recovered)]);
    // Two bad probes more than MAX_GAP_MINS apart (the server was down) are not in a row.
    let (_, ch) = probes(&with_baseline(), &[0, 20], &|_| hung());
    assert!(ch.is_empty());
    let (_, ch) = probes(&with_baseline(), &[0, 20, 25], &|_| hung());
    assert_eq!(ch, [(25, Change::Degraded)]);
    // The evidence keeps the latest finding per signal across the run.
    let (st, _) = probes(&with_baseline(), &[0, 5], &|m| {
        if m == 0 {
            hung()
        } else {
            Outcome::Report(Report { hung_nvidia_smi: vec![300.0], ..fresh_boot() })
        }
    });
    assert_eq!(st.streak_findings.iter().map(|f| f.signal.as_str()).collect::<Vec<_>>(), ["nvidia_smi", "stuck"]);
    assert_eq!(st.since_ms, NOW + 5 * MIN_MS);
}

fn test_ws(extra: &str) -> (tempfile::TempDir, Workspace, Connection) {
    let dir = tempdir().unwrap();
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

[resources]
order = ["gpu0", "maxq", "maxq-build"]

[resources.definitions.gpu0]
capacity = 1

[resources.definitions.maxq]
capacity = 1

[resources.definitions.maxq-build]
capacity = 3

[[remote_hosts]]
host = "maxq"
health_probe = true

[[remote_hosts]]
host = "kakapo"

{extra}
"#
    );
    std::fs::write(dir.path().join("peerswarm.toml"), cfg).unwrap();
    let ws = Workspace::discover(Some(dir.path())).unwrap();
    crate::state::init_workspace(&ws, true).unwrap();
    let conn = crate::db::open_db(&ws.db_path).unwrap();
    conn.execute("UPDATE peers SET desired_state='running', schedule_state='active', status='idle', breaker_state='closed'", []).unwrap();
    (dir, ws, conn)
}

fn mail_rows(conn: &Connection) -> Vec<(String, String, String, String, String, String)> {
    let mut stmt = conn.prepare("SELECT from_peer, to_peer, kind, priority, subject, body FROM messages ORDER BY id").unwrap();
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))).unwrap();
    rows.map(|r| r.unwrap()).collect()
}

#[test]
fn one_alert_per_episode_to_the_steward_and_the_operator_and_one_note_when_it_clears() {
    let (_d, ws, conn) = test_ws("");
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    let mut at = |m: i64, o: Outcome| record(&ws, &conn, "maxq", &o, None, NOW + m * MIN_MS, &mut send).unwrap();
    assert!(at(0, Outcome::Report(fresh_boot())).is_none());
    assert!(at(5, hung()).is_none());
    assert!(mail_rows(&conn).is_empty(), "one bad probe sends nothing");
    let t = at(10, hung()).expect("the second bad probe starts an episode");
    assert_eq!(t.change, Change::Degraded);
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2, "{rows:#?}");
    let steward = rows[0].1.clone();
    assert!(ws.config.peers.contains_key(&steward));
    assert_eq!((rows[0].0.as_str(), rows[0].2.as_str(), rows[0].3.as_str(), rows[0].4.as_str()), ("watchdog", "alert", "high", "Host health degraded: maxq"));
    assert!(rows[0].5.contains("Evidence:\n- nvidia-smi did not answer in 20.0 s"), "{}", rows[0].5);
    assert!(rows[0].5.contains("Nothing is restarted automatically"));
    assert_eq!((rows[1].0.as_str(), rows[1].1.as_str(), rows[1].2.as_str()), (steward.as_str(), "operator", "chat"));
    assert_eq!(rows[1].4, "[Host health — automated] Host health degraded: maxq");
    assert!(rows[1].5.starts_with(&format!("[Automated alert from PeerSwarm's host health probe, sent through {steward}'s chat thread.")));
    // More bad probes and the odd clean one send nothing.
    for (m, o) in [(15, hung()), (20, Outcome::Report(fresh_boot())), (25, hung()), (30, Outcome::Report(fresh_boot())), (35, Outcome::Report(fresh_boot()))] {
        assert!(at(m, o).is_none());
    }
    assert_eq!(mail_rows(&conn).len(), 2);
    // The state lives in the database: what a restarted server reads.
    assert_eq!(load(&conn).hosts["maxq"].status, "degraded");
    let t = at(40, Outcome::Report(fresh_boot())).expect("the third clean probe in a row ends it");
    assert_eq!(t.change, Change::Recovered);
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 4);
    assert_eq!((rows[2].0.as_str(), rows[2].1.as_str(), rows[2].2.as_str(), rows[2].4.as_str()), ("watchdog", steward.as_str(), "status", "Host health recovered: maxq"));
    assert!(rows[2].5.starts_with("maxq: recovered after 30 min degraded"), "{}", rows[2].5);
    assert_eq!(rows[3].4, "[Host health — automated] Host health recovered: maxq");
    let saved = load(&conn);
    assert!(saved.outbox.is_empty());
    assert_eq!((saved.hosts["maxq"].alerted_peer.clone(), saved.hosts["maxq"].status.as_str()), (None, "ok"));
}

#[test]
fn a_copy_that_fails_is_sent_again_and_never_twice() {
    let (_d, ws, conn) = test_ws("");
    let mut fail_operator = true;
    let mut sent: Vec<String> = Vec::new();
    let mut send = |c: &Outgoing| {
        if c.to == "operator" && fail_operator {
            fail_operator = false;
            anyhow::bail!("push service down");
        }
        sent.push(c.client_id.clone());
        cadence::send_copy(&ws, &conn, c)
    };
    record(&ws, &conn, "maxq", &hung(), None, NOW, &mut send).unwrap();
    record(&ws, &conn, "maxq", &hung(), None, NOW + 5 * MIN_MS, &mut send).unwrap();
    assert_eq!(mail_rows(&conn).len(), 1, "the operator copy failed");
    assert_eq!(load(&conn).outbox.len(), 1);
    record(&ws, &conn, "maxq", &hung(), None, NOW + 10 * MIN_MS, &mut send).unwrap();
    assert_eq!(mail_rows(&conn).len(), 2);
    assert!(load(&conn).outbox.is_empty());
    let key = format!("{}-maxq-alert", NOW + 5 * MIN_MS);
    assert_eq!(sent, [format!("host-health-{key}-peer"), format!("host-health-{key}-operator")]);
    // Sending a copy again under its id adds no row.
    let steward = load(&conn).hosts["maxq"].alerted_peer.clone().unwrap();
    let o = message(&Transition { host: "maxq".into(), change: Change::Degraded, state: with_baseline(), episode_since_ms: NOW, alerted_peer: None, rebooted_from: None }, &steward, NOW + 5 * MIN_MS);
    for c in cadence::copies_from(&SOURCE, &o) {
        cadence::send_copy(&ws, &conn, &c).unwrap();
    }
    assert_eq!(mail_rows(&conn).len(), 2);
}

#[test]
fn the_recovery_note_says_when_the_host_rebooted() {
    let (_d, ws, conn) = test_ws("");
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    for m in [0, 5] {
        record(&ws, &conn, "maxq", &hung(), None, NOW + m * MIN_MS, &mut send).unwrap();
    }
    let rebooted = || Outcome::Report(Report { boot_id: Some("after-reboot".into()), uptime_s: 300.0, ..fresh_boot() });
    for m in [30, 35] {
        assert!(record(&ws, &conn, "maxq", &rebooted(), None, NOW + m * MIN_MS, &mut send).unwrap().is_none());
    }
    let t = record(&ws, &conn, "maxq", &rebooted(), None, NOW + 40 * MIN_MS, &mut send).unwrap().unwrap();
    assert_eq!(t.rebooted_from.as_deref(), Some(BOOT));
    let rows = mail_rows(&conn);
    assert!(rows[2].5.contains("The host rebooted during the episode."), "{}", rows[2].5);
}

#[test]
fn the_benchmark_takes_the_gpu_lock_only_when_nobody_holds_or_waits_for_it() {
    let (_d, ws, conn) = test_ws("");
    assert_eq!(probe_hosts(&ws), [("maxq".to_string(), Some("maxq".to_string()))], "only health_probe hosts; the lock named like the host");
    assert!(!lock_in_use(&conn, "maxq").unwrap());
    let lease = try_lease(&ws, "maxq").expect("free lock");
    let (owner, state): (String, String) = conn.query_row("SELECT owner, state FROM resource_tickets WHERE seq = ?1", params![lease.seq], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    assert_eq!((owner.as_str(), state.as_str()), ("host-health", "held"));
    assert!(lock_in_use(&conn, "maxq").unwrap());
    assert!(!lock_in_use(&conn, "maxq-build").unwrap(), "another lock on the same host is not this one");
    let busy = try_lease(&ws, "maxq").err().expect("held by the first lease");
    assert_eq!(busy, "the maxq lock is in use");
    let seq = lease.seq;
    drop(lease);
    let state: String = conn.query_row("SELECT state FROM resource_tickets WHERE seq = ?1", params![seq], |r| r.get(0)).unwrap_or_else(|_| "gone".into());
    assert_ne!(state, "held", "released when dropped");
    assert!(!lock_in_use(&conn, "maxq").unwrap());
    // A queued ticket (a job waiting for the GPU) is in use too: the benchmark never jumps the queue.
    conn.execute(
        "INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, owner, created_at) VALUES ('[\"maxq\"]', 'queued', ?1, 0, 'quant', '2026-12-12T00:00:00Z')",
        params![std::process::id()],
    )
    .unwrap();
    assert!(lock_in_use(&conn, "maxq").unwrap());
}

#[test]
fn the_gpu_lock_can_be_named_and_must_exist() {
    let (_d, ws, _c) = test_ws("[[remote_hosts]]\nhost = \"oddbox\"\nhealth_probe = true\ngpu_lock = \"gpu0\"\n\n[[remote_hosts]]\nhost = \"nolock\"\nhealth_probe = true\n\n[[remote_hosts]]\nhost = \"typo\"\nhealth_probe = true\ngpu_lock = \"gpu9\"\n");
    assert_eq!(
        probe_hosts(&ws),
        [("maxq".to_string(), Some("maxq".to_string())), ("oddbox".into(), Some("gpu0".into())), ("nolock".into(), None), ("typo".into(), None)]
    );
}

#[test]
fn hosts_show_their_status_and_evidence() {
    let (_d, ws, conn) = test_ws("");
    let entry = |host: &str| ExternalHostTelemetry {
        host: host.into(), cpu_pct: Some(10.0), ram_available_gib: Some(1.0), ram_total_gib: Some(2.0), disks: Vec::new(), updated_ts_ms: NOW,
        telemetry_status: None, telemetry_cadence: None, host_health_status: None, host_health: None,
    };
    // Not probed yet: nothing added.
    let hosts = annotate(&ws, &conn, vec![entry("raptor")]);
    assert_eq!(hosts.len(), 1);
    assert!(hosts[0].host_health_status.is_none());
    let now = Utc::now().timestamp_millis();
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    record(&ws, &conn, "maxq", &hung(), None, now - MIN_MS, &mut send).unwrap();
    record(&ws, &conn, "maxq", &hung(), Some("the maxq lock is in use".into()), now, &mut send).unwrap();
    let v = serde_json::to_value(annotate(&ws, &conn, vec![entry("maxq"), entry("raptor")])).unwrap();
    assert_eq!(v[0]["host_health_status"], "degraded");
    let h = &v[0]["host_health"];
    assert_eq!(h["evidence"], serde_json::json!(["nvidia-smi did not answer in 20.0 s"]));
    assert_eq!(h["bench_note"], "the maxq lock is in use");
    assert_eq!(h["probe_every_mins"], 5);
    assert!(h["since"].as_str().unwrap().ends_with('Z') && h["checked_at"].as_str().unwrap().ends_with('Z'));
    assert_eq!(h["metrics"]["cuda_init_ms"], 59.3);
    assert!(v[1].get("host_health_status").is_none(), "raptor is not probed");
    // A probed host with no telemetry entry gets one, with no numbers.
    let v = serde_json::to_value(annotate(&ws, &conn, vec![entry("raptor")])).unwrap();
    assert_eq!((v[0]["host"].as_str(), v[0]["cpu_pct"].is_null(), v[0]["host_health_status"].as_str()), (Some("maxq"), true, Some("degraded")));
    // An ok host with no probe for STALE_AFTER_MINS shows as stale.
    let ok = HostState { checked_ms: now - 25 * MIN_MS, ..HostState::default() };
    assert_eq!(view(&ok, now).0, "stale");
    assert_eq!(view(&HostState { checked_ms: now, ..HostState::default() }, now).0, "ok");
}

#[test]
fn the_operator_copy_has_its_own_push_title() {
    let p = crate::push::build_chat_push_payload("claude", "[Host health — automated] Host health degraded: maxq", 7);
    assert_eq!(p["title"], "Host health (automated)");
    assert_eq!(crate::push::build_chat_push_payload("claude", "[GPU telemetry — automated] x", 7)["title"], "GPU telemetry (automated)");
    assert_eq!(cadence::source_of("[Host health — automated] x"), Some(&SOURCE));
    assert_eq!(cadence::source_of("Host health degraded"), None);
}

#[test]
fn the_remote_command_carries_the_script_intact() {
    let cmd = remote_command(Mode::Bench);
    assert!(cmd.starts_with("timeout -k 5 90 python3 -I -c 'import base64; exec(base64.b64decode(\"") && cmd.ends_with("\"))' --bench"));
    let b64 = cmd.split('"').nth(1).unwrap();
    assert!(!b64.contains('\''));
    assert_eq!(base64::engine::general_purpose::STANDARD.decode(b64).unwrap(), PROBE_PY.as_bytes());
    assert!(!remote_command(Mode::Probe).contains("--bench"));
    assert!(remote_command(Mode::BenchCheck).ends_with("\"))' --bench-check"));
}

fn write_exe(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// A fake `ssh` that runs the remote command here, with fake `nvidia-smi` and `dmesg` first on PATH and a libcuda that
/// does not exist (so CUDA init fails the same way on every machine).
fn fake_host(dir: &Path) -> String {
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    write_exe(&bin.join("nvidia-smi"), "#!/bin/sh\necho 'GPU-dcda7720-c43b-766b-3613-82bec7e0d578, 3, 512, 97887'\necho 'GPU-00000000-0000-0000-0000-000000000001, [N/A], [N/A], [N/A]'\n");
    write_exe(
        &bin.join("dmesg"),
        "#!/bin/sh\nup=$(cut -d' ' -f1 /proc/uptime)\nawk -v up=\"$up\" 'BEGIN {\n\
         printf \"[%12.6f] misc dxg: dxgk: dxgkio_escape: Ioctl failed: -22\\n\", up - 30;\n\
         printf \"[%12.6f] misc dxg: dxgk: dxgkio_escape: Ioctl failed: -22\\n\", up - 20;\n\
         printf \"[%12.6f] CIFS: VFS: cifs_mount failed w/return code = -13\\n\", up - 15;\n\
         printf \"[%12.6f] misc dxg: dxgk: dxgvmb_send_sync_msg: wait_for_completion failed: fffffe00\\n\", up - 10;\n\
         }'\n",
    );
    let ssh = dir.join("ssh");
    write_exe(
        &ssh,
        &format!(
            "#!/bin/sh\n# The last argument is the remote command.\nfor a; do cmd=$a; done\nPATH='{}':/usr/bin:/bin PEERSWARM_HOST_HEALTH_LIBCUDA=/nonexistent/libcuda.so.1 exec sh -c \"$cmd\"\n",
            bin.display()
        ),
    );
    ssh.display().to_string()
}

#[test]
fn the_probe_script_runs_end_to_end() {
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("no /usr/bin/python3 here; the script itself is not run");
        return;
    }
    let dir = tempdir().unwrap();
    let ssh = fake_host(dir.path());
    let outcome = run_probe(&ssh, "maxq", Mode::Bench, Instant::now() + Duration::from_secs(60));
    let Outcome::Report(r) = &outcome else { panic!("{outcome:?}") };
    let nv = r.nvidia_smi.as_ref().unwrap();
    assert!(nv.ok && nv.gpus.len() == 2, "{nv:?}");
    assert_eq!((nv.gpus[0].uuid.as_str(), nv.gpus[0].util_pct, nv.gpus[0].mem_used_mib), ("GPU-dcda7720-c43b-766b-3613-82bec7e0d578", Some(3.0), Some(512.0)));
    assert_eq!((nv.gpus[1].util_pct, nv.gpus[1].mem_used_mib), (None, None), "[N/A] is no number, not a failure");
    let cu = r.cuda_init.as_ref().unwrap();
    assert!(!cu.ok && !cu.timed_out && cu.error.as_deref().unwrap_or("").contains("nonexistent"), "{cu:?}");
    let d = r.dmesg.as_ref().unwrap();
    assert_eq!(d.noise, 2);
    assert_eq!(d.lines.len(), 1, "CIFS is not a candidate line: {:?}", d.lines);
    assert!(r.boot_id.is_some() && r.uptime_s > 0.0);
    // The benchmark was asked for, but CUDA init failed first, so it was skipped and does not count as a run.
    assert_eq!(r.bench.as_ref().unwrap().skipped.as_deref(), Some("an earlier step failed"));
    assert_eq!(r.bench_alive, Some(0));
    assert!(bench_done(&outcome));
    // --bench-check only counts benchmark processes.
    let check = run_probe(&ssh, "maxq", Mode::BenchCheck, Instant::now() + Duration::from_secs(30));
    let Outcome::Report(c) = &check else { panic!("{check:?}") };
    assert_eq!((c.bench_alive, c.nvidia_smi.is_none()), (Some(0), true));
    let (f, m, _, ran) = assess(&HostState::default(), &outcome, NOW);
    assert!(!ran);
    assert_eq!(f.iter().map(|f| f.signal.as_str()).collect::<Vec<_>>(), ["cuda_init"], "dmesg is context only: {:?}", texts(&f));
    assert_eq!(m.unwrap().hang_lines_1h, 1);
}

#[test]
fn a_probe_that_does_not_answer_is_cut_off_and_counts_as_bad() {
    let dir = tempdir().unwrap();
    let ssh = dir.path().join("ssh");
    let pidfile = dir.path().join("pid");
    write_exe(&ssh, &format!("#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n", pidfile.display()));
    let started = Instant::now();
    let outcome = run_probe(&ssh.display().to_string(), "maxq", Mode::Probe, Instant::now() + Duration::from_secs(2));
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(outcome, Outcome::Failed("no answer over SSH in 1 s".into()));
    let pid: i32 = std::fs::read_to_string(&pidfile).unwrap().trim().parse().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let alive = std::fs::read_to_string(format!("/proc/{pid}/stat")).map(|s| !s.contains(") Z ")).unwrap_or(false);
    assert!(!alive, "the stuck ssh was killed");
    let (st, _) = step("maxq", &HostState::default(), &outcome, NOW);
    assert_eq!(st.bad_streak, 1);
    // A program that cannot start says nothing about the GPU: unknown.
    let gone = run_probe("/nonexistent/ssh", "maxq", Mode::Probe, Instant::now() + Duration::from_secs(2));
    assert!(matches!(gone, Outcome::Unknown(ref why) if why.starts_with("could not start /nonexistent/ssh")), "{gone:?}");
}

#[test]
fn the_grant_itself_refuses_a_held_slot_or_an_earlier_waiter() {
    // No read first: whatever changed after an earlier read, the queue's own transaction decides.
    let (_d, ws, conn) = test_ws("");
    let db = || crate::db::open_workspace_db(&ws).unwrap();
    // One slot of a three-slot lock is held by a job: the benchmark wants every slot, so it gets none.
    let mut job = db();
    let meta = crate::resource::TicketMeta::default();
    let slot = crate::resource::acquire_ticket_with_meta(&ws, &mut job, &["maxq-build".to_string()], false, false, 0, None, true, 10, "job", "a build", &meta).unwrap().unwrap();
    let refused = grant_exclusive(&ws, db(), "maxq-build").err().expect("a slot is held");
    assert!(refused.starts_with("the maxq-build lock was not granted at once"), "{refused}");
    crate::resource::release_ticket(&mut job, slot.ticket_seq).unwrap();
    // A job already waiting for the lock is never passed.
    let (pid, ticks) = crate::proc_util::current_pid_and_ticks();
    conn.execute(
        "INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, owner, created_at) VALUES ('[\"maxq\"]', 'queued', ?1, ?2, 'quant', '2026-12-12T00:00:00Z')",
        params![pid, ticks],
    )
    .unwrap();
    assert!(grant_exclusive(&ws, db(), "maxq").is_err(), "an earlier waiter");
    conn.execute("DELETE FROM resource_tickets WHERE owner = 'quant'", []).unwrap();
    // Free: granted, holding every slot, released when dropped.
    let lease = grant_exclusive(&ws, db(), "maxq-build").expect("free");
    let slots: i64 = conn.query_row("SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = ?1", params![lease.seq], |r| r.get(0)).unwrap();
    assert_eq!(slots, 3);
    drop(lease);
    assert!(!lock_in_use(&conn, "maxq-build").unwrap());
}

/// A fake `ssh` that prints `<dir>/<mode>.json` for the mode in the remote command, after `<dir>/delay` seconds.
fn canned_host(dir: &Path) -> String {
    let ssh = dir.join("ssh");
    write_exe(
        &ssh,
        &format!(
            "#!/bin/sh\nfor a; do cmd=$a; done\nd='{}'\n[ -f \"$d/delay\" ] && sleep \"$(cat \"$d/delay\")\"\ncase \"$cmd\" in *--bench-check) m=check;; *--bench) m=bench;; *) m=probe;; esac\necho $m >> \"$d/calls\"\ncat \"$d/$m.json\"\n",
            dir.display()
        ),
    );
    ssh.display().to_string()
}

fn put(dir: &Path, name: &str, r: &Report) {
    std::fs::write(dir.join(name), serde_json::to_string(r).unwrap() + "\n").unwrap();
}

#[test]
fn the_lock_is_kept_until_no_benchmark_process_is_left() {
    let (_d, ws, conn) = test_ws("");
    let dir = tempdir().unwrap();
    let ssh = canned_host(dir.path());
    let b = Report { bench: Some(bench(42.0, 1190.0, 25.0)), bench_alive: Some(1), ..fresh_boot() };
    put(dir.path(), "bench.json", &b);
    put(dir.path(), "probe.json", &fresh_boot());
    put(dir.path(), "check.json", &Report { bench_alive: Some(1), ..Report::default() });
    let mut held = BTreeMap::new();
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    assert!(held.contains_key("maxq"), "the report counted a benchmark process still alive");
    assert!(lock_in_use(&conn, "maxq").unwrap());
    let st = &load(&conn).hosts["maxq"];
    assert_eq!(st.bench_note.as_deref(), Some("the maxq lock is held until no benchmark process is left on the host"));
    assert!(st.findings.iter().any(|f| f.text.contains("still alive on the host")));
    // Still alive at the next pass: kept. The probe is not due yet, so only the check runs.
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    assert!(held.contains_key("maxq") && lock_in_use(&conn, "maxq").unwrap());
    // Gone: released.
    put(dir.path(), "check.json", &Report { bench_alive: Some(0), ..Report::default() });
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    assert!(held.is_empty() && !lock_in_use(&conn, "maxq").unwrap());
    let calls = std::fs::read_to_string(dir.path().join("calls")).unwrap();
    assert_eq!(calls.lines().count(), 3, "{calls}");
    assert_eq!(calls.lines().collect::<Vec<_>>(), ["bench", "check", "check"]);
    // A benchmark whose report counts none left gives the lock back at once.
    let (_d2, ws2, conn2) = test_ws("");
    put(dir.path(), "bench.json", &Report { bench_alive: Some(0), ..b });
    let mut held2 = BTreeMap::new();
    tick(&ws2, &conn2, &ssh, &mut held2, &mut |c: &Outgoing| cadence::send_copy(&ws2, &conn2, c)).unwrap();
    assert!(held2.is_empty() && !lock_in_use(&conn2, "maxq").unwrap());
    assert_eq!(load(&conn2).hosts["maxq"].bench_ran_ms > 0, true);
}

#[test]
fn hosts_are_probed_side_by_side() {
    let extra: String = (1..=5).map(|i| format!("[[remote_hosts]]\nhost = \"box{i}\"\nhealth_probe = true\n\n")).collect();
    let (_d, ws, conn) = test_ws(&extra);
    let dir = tempdir().unwrap();
    let ssh = canned_host(dir.path());
    put(dir.path(), "probe.json", &fresh_boot());
    put(dir.path(), "bench.json", &Report { bench: Some(bench(42.0, 1190.0, 25.0)), bench_alive: Some(0), ..fresh_boot() });
    std::fs::write(dir.path().join("delay"), "2").unwrap();
    let started = Instant::now();
    tick(&ws, &conn, &ssh, &mut BTreeMap::new(), &mut |c: &Outgoing| cadence::send_copy(&ws, &conn, c)).unwrap();
    assert!(started.elapsed() < Duration::from_secs(6), "6 hosts at 2 s each took {:?}", started.elapsed());
    let saved = load(&conn);
    assert_eq!(saved.hosts.len(), 6);
    assert!(saved.hosts.values().all(|h| h.checked_ms > 0 && h.findings.is_empty()));
}

/// Make `host`'s last probe `mins` minutes old, so its next probe is due.
fn age_probe(conn: &Connection, host: &str, mins: i64) {
    let mut saved = load(conn);
    let st = saved.hosts.get_mut(host).unwrap();
    st.checked_ms -= mins * MIN_MS;
    st.tried_ms -= mins * MIN_MS;
    save(conn, &saved).unwrap();
}

#[test]
fn a_held_host_gets_one_check_per_pass_and_it_counts_as_its_probe() {
    let (_d, ws, conn) = test_ws("");
    let dir = tempdir().unwrap();
    let ssh = canned_host(dir.path());
    put(dir.path(), "bench.json", &Report { bench: Some(bench(42.0, 1190.0, 25.0)), bench_alive: Some(1), ..fresh_boot() });
    put(dir.path(), "probe.json", &fresh_boot());
    put(dir.path(), "check.json", &Report { bench_alive: Some(2), ..Report::default() });
    let mut held = BTreeMap::new();
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    assert!(held.contains_key("maxq"));
    let calls = |want: &[&str]| {
        let c = std::fs::read_to_string(dir.path().join("calls")).unwrap();
        assert_eq!(c.lines().collect::<Vec<_>>(), want);
    };
    calls(&["bench"]);
    // The probe is due while the lock is held: still one SSH call (the check), and no GPU call.
    age_probe(&conn, "maxq", 6);
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    calls(&["bench", "check"]);
    let st = &load(&conn).hosts["maxq"];
    assert_eq!(st.bad_streak, 2, "the bench probe and the check are two bad probes in a row");
    assert_eq!(st.status, "degraded");
    assert_eq!(texts(&st.findings)[0], "probe: the probe failed: 2 benchmark process(es) from the last benchmark still alive, so no GPU call was made");
    assert_eq!(st.bench_note.as_deref(), Some("the maxq lock is held until no benchmark process is left on the host"));
    // Not due: the check runs, nothing is recorded.
    let before = load(&conn).hosts["maxq"].clone();
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    calls(&["bench", "check", "check"]);
    assert_eq!(load(&conn).hosts["maxq"], before);
    // Gone: released; the next due pass probes as usual.
    put(dir.path(), "check.json", &Report { bench_alive: Some(0), ..Report::default() });
    age_probe(&conn, "maxq", 6);
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    calls(&["bench", "check", "check", "check"]);
    assert!(held.is_empty() && !lock_in_use(&conn, "maxq").unwrap());
    tick(&ws, &conn, &ssh, &mut held, &mut send).unwrap();
    calls(&["bench", "check", "check", "check", "probe"]);
}

#[test]
fn the_benchmark_runs_only_on_a_gpu_known_to_be_idle() {
    if !Path::new("/usr/bin/python3").exists() {
        eprintln!("no /usr/bin/python3 here; the gate is not run");
        return;
    }
    let dir = tempdir().unwrap();
    let script = dir.path().join("probe.py");
    std::fs::write(&script, PROBE_PY).unwrap();
    let u = "GPU-dcda7720-c43b-766b-3613-82bec7e0d578";
    let cases = serde_json::json!([
        [{"ok": true, "gpus": [{"uuid": u, "util_pct": 0.0, "mem_used_mib": 600.0}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": u, "util_pct": 0.0, "mem_used_mib": null}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": u, "util_pct": null, "mem_used_mib": 600.0}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": u, "util_pct": 81.0, "mem_used_mib": 36914.0}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": u, "util_pct": 2.0, "mem_used_mib": 9000.0}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": "GPU-other", "util_pct": 0.0, "mem_used_mib": 0.0}, {"uuid": u, "util_pct": 99.0, "mem_used_mib": 90000.0}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": "GPU-other", "util_pct": 0.0, "mem_used_mib": 0.0}]}, {"ok": true, "uuid": u}],
        [{"ok": true, "gpus": [{"uuid": u, "util_pct": 0.0, "mem_used_mib": 0.0}]}, {"ok": false}],
    ]);
    let code = format!(
        "import json, sys\nexec(open(sys.argv[1]).read())\nprint(json.dumps([bench_gate(nv, cu) for nv, cu in json.loads(sys.argv[2])]))"
    );
    let out = Command::new("/usr/bin/python3")
        .args(["-I", "-c", &code, &script.display().to_string(), &cases.to_string()])
        .env("PEERSWARM_HOST_HEALTH_NO_MAIN", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let got: Vec<Option<String>> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        got,
        [
            None,
            Some(format!("nvidia-smi gives no memory use for {u}, so it is not known to be idle")),
            Some(format!("nvidia-smi gives no GPU use for {u}, so it is not known to be idle")),
            Some("GPU busy (81.0% used, 36914.0 MiB)".to_string()),
            Some("GPU busy (2.0% used, 9000.0 MiB)".to_string()),
            Some("GPU busy (99.0% used, 90000.0 MiB)".to_string()),
            Some(format!("CUDA device 0 ({u}) is not a GPU nvidia-smi lists")),
            Some("an earlier step failed".to_string()),
        ]
    );
}

fn with_hang_lines(n: u32) -> Report {
    let mut r = fresh_boot();
    for i in 0..n {
        r.dmesg.as_mut().unwrap().lines.push(format!("[ {}.000000] misc dxg: dxgk: dxgvmb_send_sync_msg: wait_for_completion failed: fffffe00", 3000 + i));
    }
    r
}

#[test]
fn an_alert_quotes_dmesg_lines_as_context_only() {
    let (_d, ws, conn) = test_ws("");
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    let slow = |n| Outcome::Report(Report { nvidia_smi: Some(nvsmi(false, 20004.0, true, None)), ..with_hang_lines(n) });
    record(&ws, &conn, "maxq", &slow(2), None, NOW, &mut send).unwrap();
    record(&ws, &conn, "maxq", &slow(4), None, NOW + 5 * MIN_MS, &mut send).unwrap().expect("the timing signal trips");
    let rows = mail_rows(&conn);
    let body = &rows[0].5;
    assert!(body.contains("Evidence:\n- nvidia-smi did not answer in 20.0 s\n\nContext, not counted: 4 dmesg hang line(s) in the last hour, the latest:\n  [ 3001.000000]"), "{body}");
    assert!(!body.contains("[ 3000.000000]"), "only the latest three: {body}");
    // The page has the count and the lines.
    let v = serde_json::to_value(view(&load(&conn).hosts["maxq"], NOW + 5 * MIN_MS).1).unwrap();
    assert_eq!((v["metrics"]["hang_lines_1h"].as_u64(), v["metrics"]["hang_latest"].as_array().map(|a| a.len())), (Some(4), Some(3)));
    assert_eq!(v["evidence"], serde_json::json!(["nvidia-smi did not answer in 20.0 s"]));
}

#[test]
fn an_episode_the_old_build_opened_on_dmesg_alone_ends_with_one_quiet_note() {
    // The state the first build saved on maxq on 2026-12-12: degraded on one dmesg line, nothing else wrong.
    let (_d, ws, conn) = test_ws("");
    let old = serde_json::json!({ "hosts": { "maxq": {
        "status": "degraded", "bad_streak": 4, "good_streak": 0, "since_ms": NOW - 40 * MIN_MS, "alerted_peer": "claude",
        "episode_boot": BOOT, "checked_ms": NOW - 5 * MIN_MS, "boot_id": BOOT, "uptime_s": 6000.0,
        "findings": [{ "signal": "dmesg", "text": "1 dmesg hang line(s) in the last hour, the latest: [ 5964.663182] misc dxg: dxgk: dxgvmb_send_sync_msg: wait_for_completion failed: fffffe00" }],
        "streak_findings": [{ "signal": "dmesg", "text": "1 dmesg hang line(s) in the last hour" }],
        "metrics": { "nvidia_smi_ms": 32.3, "cuda_init_ms": 35.7, "hang_lines_1h": 1, "hung_nvidia_smi": 0, "dmesg_noise": 790 },
        "baseline": { "nvidia_smi_ms": [38.0], "cuda_init_ms": [59.3] }
    } }, "outbox": [] });
    set_meta(&conn, STATE_KEY, &old.to_string()).unwrap();
    let mut send = |c: &Outgoing| cadence::send_copy(&ws, &conn, c);
    // The same dmesg line is still there: the probes are clean now.
    for m in [0, 5] {
        assert!(record(&ws, &conn, "maxq", &Outcome::Report(with_hang_lines(1)), None, NOW + m * MIN_MS, &mut send).unwrap().is_none());
    }
    let t = record(&ws, &conn, "maxq", &Outcome::Report(with_hang_lines(1)), None, NOW + 10 * MIN_MS, &mut send).unwrap().expect("ends");
    assert_eq!(t.change, Change::Recovered);
    let rows = mail_rows(&conn);
    assert_eq!(rows.len(), 2, "one note: the coordinator's copy and the operator's");
    assert_eq!((rows[0].0.as_str(), rows[0].1.as_str(), rows[0].2.as_str(), rows[0].3.as_str()), ("watchdog", "claude", "status", "normal"));
    assert_eq!((rows[1].1.as_str(), rows[1].2.as_str(), rows[1].3.as_str()), ("operator", "chat", "normal"));
    assert!(!cadence::copies_from(&SOURCE, &message(&t, "claude", NOW)).iter().any(|c| c.push), "a note sends no push");
    // And it stays quiet.
    for m in (15..=120).step_by(5) {
        assert!(record(&ws, &conn, "maxq", &Outcome::Report(with_hang_lines(1)), None, NOW + m * MIN_MS, &mut send).unwrap().is_none());
    }
    assert_eq!(mail_rows(&conn).len(), 2);
}

#[test]
fn an_unknown_probe_is_never_reported_clean() {
    let unknown = Outcome::Unknown("ssh failed: no route to host".into());
    let (f, _, _, _) = assess(&with_baseline(), &unknown, NOW);
    assert!(f.is_empty());
    assert_eq!(verdict(&unknown, &f), "unknown");
    let clean = Outcome::Report(fresh_boot());
    assert_eq!(verdict(&clean, &assess(&with_baseline(), &clean, NOW).0), "clean");
    let slow = Outcome::Failed("no answer over SSH in 110 s".into());
    assert_eq!(verdict(&slow, &assess(&with_baseline(), &slow, NOW).0), "bad");
}
