//! Host health probe (#677): notice when a host's GPU driver path degrades, and say so. It never restarts anything.
//!
//! Seen on maxq (WSL2, RTX PRO 6000 Max-Q) on 2026-12-12: after 23 days up its quant ran 2.2x slower per layer,
//! nvidia-smi calls hung in D state, dmesg had dxg `wait_for_completion` failures, and a reboot fixed it all. On a fresh
//! boot nvidia-smi answers in about 55 ms and CUDA init takes about 50 ms; dmesg there still prints
//! `dxgkio_escape: Ioctl failed: -22` all the time (593 lines in the first 44 minutes), so that line is noise. The WSL
//! kernel has the hung-task detector off (`hung_task_timeout_secs = 0`), so a stuck nvidia-smi never shows up in dmesg
//! as "blocked for more than"; the probe counts stuck nvidia-smi processes itself.
//!
//! For each `[[remote_hosts]]` entry with `health_probe = true`, `peerswarm serve` runs `host_health_probe.py` on the
//! host over SSH every `PROBE_EVERY_MINS`, with hard time limits on the host and here. A probe is **bad** when any of
//! these hold (each one is a finding, with its numbers):
//!
//! - nvidia-smi or CUDA init (`cuInit` through libcuda) fails, does not answer in 20 s, or takes longer than
//!   `SLOW_X` times its fresh-boot baseline (and at least `NVSMI_SLOW_FLOOR_MS` / `CUINIT_SLOW_FLOOR_MS`);
//! - dmesg has a hang line in the last hour: `wait_for_completion`, `blocked for more than N seconds`, a soft or hard
//!   lockup, an RCU stall, a dxg time out, or an Xid. Known-noise lines never count;
//! - an nvidia-smi process has been stuck in D state for 10 s or more, or a child of an earlier probe is still alive;
//! - the benchmark (below) failed, or its sync round trip took more than `BENCH_SYNC_SLOW_X` times the fresh-boot
//!   value, or a copy ran at under `BENCH_BW_LOW_X` of it. A bad benchmark counts until a newer one passes or the
//!   host reboots, and it is retried on every probe while the lock is free;
//! - the probe itself failed: no SSH connection, no answer in time, or no report. It fails closed.
//!
//! **Benchmark**: at most every `BENCH_EVERY_MINS`, and only when the host's GPU lock (`gpu_lock`, default the lock
//! named like the host) has no holder and nothing queued. It takes the lock through the normal resource queue in one
//! try with no backfill, so it never takes a GPU from a job or jumps a queued one, and releases it right after. The
//! script then runs it only if the GPU shows at most 10% use and 4 GiB in use. It measures a small memset plus
//! synchronize round trip (median of 300), a 256 MiB device-to-device copy and a 64 MiB pinned host-to-device copy,
//! in about a second.
//!
//! **Baseline**: the median of the last `BASELINE_KEEP` values from clean probes in the first `FRESH_BOOT_HOURS` of a
//! boot, kept across boots. Until there is one, the time limits use the floors only and the benchmark is not judged.
//!
//! **Episodes**: `ENTER_AFTER` bad probes in a row (no more than `MAX_GAP_MINS` apart) make a host `degraded` and send
//! one alert, with the evidence, to the duty steward and to the operator, through #676's outbox (`AlertSource`).
//! `CLEAR_AFTER` clean probes in a row end the episode with one note to the same coordinator. The state is one
//! `schema_meta` value, so a restart repeats nothing. `host_telemetry` entries and `GET /api/hosts` carry
//! `host_health_status` (`ok`, `degraded`, or `stale` when no probe ran for `STALE_AFTER_MINS`) and `host_health`.

use crate::config::Workspace;
use crate::db::{append_swarm_log, get_meta, set_meta};
use crate::jobs::BoundedSshOutcome;
use crate::telemetry_cadence::{self as cadence, AlertSource, Outgoing, Owed};
use crate::usage::ExternalHostTelemetry;
use anyhow::Result;
use base64::Engine as _;
use chrono::{TimeZone, Utc};
use regex::Regex;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

pub const SOURCE: AlertSource = AlertSource {
    tag: "[Host health — automated]",
    push_title: "Host health (automated)",
    check: "host health probe",
    id_prefix: "host-health",
    log_area: "host-health",
};

pub const PROBE_EVERY_MINS: i64 = 5;
pub const BENCH_EVERY_MINS: i64 = 60;
/// Two probes further apart than this are not "in a row".
pub const MAX_GAP_MINS: i64 = 15;
pub const ENTER_AFTER: u32 = 2;
pub const CLEAR_AFTER: u32 = 3;
/// With no probe for this long, an `ok` host shows as `stale`.
pub const STALE_AFTER_MINS: i64 = 20;
pub const HANG_WINDOW_S: f64 = 3600.0;
pub const FRESH_BOOT_HOURS: f64 = 6.0;
pub const BASELINE_KEEP: usize = 12;
pub const SLOW_X: f64 = 8.0;
pub const NVSMI_SLOW_FLOOR_MS: f64 = 1500.0;
pub const CUINIT_SLOW_FLOOR_MS: f64 = 2000.0;
pub const BENCH_SYNC_SLOW_X: f64 = 2.0;
pub const BENCH_BW_LOW_X: f64 = 0.5;
/// The whole probe on the host (`timeout -k 5`), and the wait here, which covers SSH set-up too.
pub const REMOTE_TIMEOUT_SECS: u64 = 90;
const SSH_WAIT: Duration = Duration::from_secs(110);
const MAX_OUTPUT: usize = 256 * 1024;
/// The benchmark's lease is granted for at most this long.
const BENCH_LEASE_SECS: u64 = 180;
const STATE_KEY: &str = "host_health_state";
const MIN_MS: i64 = 60_000;
const PROBE_PY: &str = include_str!("host_health_probe.py");

// ---------------------------------------------------------------------------------------------------------------
// What the probe prints.

/// One step of the probe. Each step fills the fields it has.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StepResult {
    #[serde(default)]
    pub ok: bool,
    /// Wall time on the host, child start included.
    #[serde(default)]
    pub ms: Option<f64>,
    /// The time the child measured itself (CUDA init: `dlopen` and `cuInit`).
    #[serde(default)]
    pub inner_ms: Option<f64>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub skipped: Option<String>,
    #[serde(default)]
    pub util_pct: Option<f64>,
    #[serde(default)]
    pub mem_used_mib: Option<f64>,
    #[serde(default)]
    pub ctx_ms: Option<f64>,
    #[serde(default)]
    pub sync_us: Option<f64>,
    #[serde(default)]
    pub dtod_gbps: Option<f64>,
    #[serde(default)]
    pub htod_gbps: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DmesgResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default)]
    pub error: Option<String>,
    /// Lines from the last 65 minutes that might matter (known noise left out), oldest first.
    #[serde(default)]
    pub lines: Vec<String>,
    /// Known-noise lines in that window.
    #[serde(default)]
    pub noise: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Report {
    #[serde(default)]
    pub uptime_s: f64,
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub kernel: Option<String>,
    /// Ages (s) of nvidia-smi processes in D state for 10 s or more.
    #[serde(default)]
    pub hung_nvidia_smi: Vec<f64>,
    /// Children of earlier probes still alive after a minute.
    #[serde(default)]
    pub stuck_probe_procs: u32,
    #[serde(default)]
    pub nvidia_smi: Option<StepResult>,
    #[serde(default)]
    pub cuda_init: Option<StepResult>,
    #[serde(default)]
    pub dmesg: Option<DmesgResult>,
    #[serde(default)]
    pub bench: Option<StepResult>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Report(Report),
    /// No report: the reason. Counts as a bad probe.
    Failed(String),
}

// ---------------------------------------------------------------------------------------------------------------
// What is kept between probes.

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Finding {
    /// `nvidia_smi`, `cuda_init`, `dmesg`, `stuck`, `bench` or `probe`.
    pub signal: String,
    pub text: String,
}

fn finding(signal: &str, text: String) -> Finding {
    Finding { signal: signal.to_string(), text }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Baseline {
    #[serde(default)]
    pub nvidia_smi_ms: Vec<f64>,
    #[serde(default)]
    pub cuda_init_ms: Vec<f64>,
    #[serde(default)]
    pub sync_us: Vec<f64>,
    #[serde(default)]
    pub dtod_gbps: Vec<f64>,
    #[serde(default)]
    pub htod_gbps: Vec<f64>,
}

fn median(v: &[f64]) -> Option<f64> {
    let mut s: Vec<f64> = v.iter().copied().filter(|x| x.is_finite()).collect();
    if s.is_empty() {
        return None;
    }
    s.sort_by(|a, b| a.total_cmp(b));
    let n = s.len();
    Some(if n % 2 == 1 { s[n / 2] } else { (s[n / 2 - 1] + s[n / 2]) / 2.0 })
}

fn keep_last(v: &mut Vec<f64>, x: Option<f64>) {
    if let Some(x) = x.filter(|x| x.is_finite() && *x > 0.0) {
        v.push(x);
        let extra = v.len().saturating_sub(BASELINE_KEEP);
        v.drain(..extra);
    }
}

/// The last benchmark that ran, kept until a newer one runs or the host reboots.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BenchRecord {
    pub at_ms: i64,
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub ctx_ms: Option<f64>,
    #[serde(default)]
    pub sync_us: Option<f64>,
    #[serde(default)]
    pub dtod_gbps: Option<f64>,
    #[serde(default)]
    pub htod_gbps: Option<f64>,
    /// Why it counts as bad. Empty when it passed.
    #[serde(default)]
    pub bad: Vec<String>,
}

/// The last probe's numbers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Metrics {
    #[serde(default)]
    pub nvidia_smi_ms: Option<f64>,
    #[serde(default)]
    pub cuda_init_ms: Option<f64>,
    #[serde(default)]
    pub hang_lines_1h: u32,
    #[serde(default)]
    pub hung_nvidia_smi: u32,
    #[serde(default)]
    pub dmesg_noise: u32,
}

fn ok_status() -> String {
    "ok".into()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostState {
    /// `ok` or `degraded`.
    #[serde(default = "ok_status")]
    pub status: String,
    #[serde(default)]
    pub bad_streak: u32,
    #[serde(default)]
    pub good_streak: u32,
    /// When the episode started (unix ms); 0 while ok.
    #[serde(default)]
    pub since_ms: i64,
    /// The coordinator the episode's alert went to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alerted_peer: Option<String>,
    /// The boot id when the episode started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode_boot: Option<String>,
    /// When the last probe finished (unix ms).
    #[serde(default)]
    pub checked_ms: i64,
    /// The last probe's findings.
    #[serde(default)]
    pub findings: Vec<Finding>,
    /// Findings over the current run of bad probes (the latest per signal): the alert's evidence.
    #[serde(default)]
    pub streak_findings: Vec<Finding>,
    #[serde(default)]
    pub metrics: Option<Metrics>,
    #[serde(default)]
    pub boot_id: Option<String>,
    #[serde(default)]
    pub uptime_s: Option<f64>,
    #[serde(default)]
    pub bench: Option<BenchRecord>,
    /// When a benchmark last ran (unix ms).
    #[serde(default)]
    pub bench_ran_ms: i64,
    /// Why the last due benchmark did not run.
    #[serde(default)]
    pub bench_note: Option<String>,
    #[serde(default)]
    pub baseline: Baseline,
}

impl Default for HostState {
    fn default() -> Self {
        Self {
            status: ok_status(),
            bad_streak: 0,
            good_streak: 0,
            since_ms: 0,
            alerted_peer: None,
            episode_boot: None,
            checked_ms: 0,
            findings: Vec::new(),
            streak_findings: Vec::new(),
            metrics: None,
            boot_id: None,
            uptime_s: None,
            bench: None,
            bench_ran_ms: 0,
            bench_note: None,
            baseline: Baseline::default(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Saved {
    #[serde(default)]
    pub hosts: BTreeMap<String, HostState>,
    #[serde(default)]
    pub outbox: Vec<Owed>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Degraded,
    Recovered,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Transition {
    pub host: String,
    pub change: Change,
    /// The state after this probe.
    pub state: HostState,
    /// When the episode started.
    pub episode_since_ms: i64,
    /// For `Recovered`: the coordinator that got the alert.
    pub alerted_peer: Option<String>,
    /// For `Recovered`: the boot id when the episode started, if it is not the current one.
    pub rebooted_from: Option<String>,
}

// ---------------------------------------------------------------------------------------------------------------
// Judging one probe.

fn hang_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)wait_for_completion|blocked for more than \d+ seconds|\b(soft|hard) lockup\b|\brcu\b.*\bstalls?\b|dxg.*\b(timed out|timeout)\b|\bXid\b",
        )
        .expect("hang pattern")
    })
}

/// Lines that a healthy host prints too. They never count, even if a pattern above matched them.
pub const NOISE: [&str; 2] = ["dxgkio_escape: Ioctl failed: -22", "dxgkio_query_adapter_info: Ioctl failed: -2"];

/// The dmesg lines that are hang signatures and were printed in the last hour before `uptime_s`.
pub fn hang_lines(lines: &[String], uptime_s: f64) -> Vec<String> {
    lines
        .iter()
        .filter(|l| {
            let ts = l.trim_start().strip_prefix('[').and_then(|r| r.split(']').next()).and_then(|t| t.trim().parse::<f64>().ok());
            ts.is_some_and(|t| t >= uptime_s - HANG_WINDOW_S && t <= uptime_s + 60.0)
        })
        .filter(|l| !NOISE.iter().any(|n| l.contains(n)))
        .filter(|l| hang_re().is_match(l))
        .cloned()
        .collect()
}

fn fmt_ms(v: f64) -> String {
    if v >= 10_000.0 { format!("{:.1} s", v / 1000.0) } else { format!("{v:.0} ms") }
}

/// A latency step: a finding when it failed, did not answer, or was slow against its baseline.
fn judge_latency(name: &str, signal: &str, step: Option<&StepResult>, base: Option<f64>, floor_ms: f64, out: &mut Vec<Finding>) -> Option<f64> {
    let Some(s) = step else {
        out.push(finding(signal, format!("{name}: no result")));
        return None;
    };
    if s.skipped.is_some() {
        return None; // The reason (stuck earlier probes) is its own finding.
    }
    if s.timed_out {
        out.push(finding(signal, format!("{name} did not answer in {}", s.ms.map(fmt_ms).unwrap_or_else(|| "time".into()))));
        return None;
    }
    if !s.ok {
        out.push(finding(signal, format!("{name} failed: {}", s.error.as_deref().unwrap_or("no reason given"))));
        return None;
    }
    let ms = s.inner_ms.or(s.ms)?;
    let limit = base.map(|b| (b * SLOW_X).max(floor_ms)).unwrap_or(floor_ms);
    if ms > limit {
        let against = base.map(|b| format!(" against a fresh-boot {} ({:.0}x)", fmt_ms(b), ms / b.max(0.001))).unwrap_or_default();
        out.push(finding(signal, format!("{name} took {}{against}; the limit is {}", fmt_ms(ms), fmt_ms(limit))));
    }
    Some(ms)
}

/// Judge a benchmark that ran against the baseline.
pub fn judge_bench(s: &StepResult, base: &Baseline, at_ms: i64, boot_id: Option<String>) -> BenchRecord {
    let mut bad = Vec::new();
    if s.timed_out {
        bad.push(format!("the benchmark did not answer in {}", s.ms.map(fmt_ms).unwrap_or_else(|| "time".into())));
    } else if !s.ok {
        bad.push(format!("the benchmark failed: {}", s.error.as_deref().unwrap_or("no reason given")));
    } else {
        if let (Some(v), Some(b)) = (s.sync_us, median(&base.sync_us)) {
            if v > b * BENCH_SYNC_SLOW_X {
                bad.push(format!("sync round trip {v:.0} µs against a fresh-boot {b:.0} µs ({:.1}x)", v / b));
            }
        }
        for (label, v, b) in [("device copy", s.dtod_gbps, median(&base.dtod_gbps)), ("host-to-device copy", s.htod_gbps, median(&base.htod_gbps))] {
            if let (Some(v), Some(b)) = (v, b) {
                if v < b * BENCH_BW_LOW_X {
                    bad.push(format!("{label} {v:.1} GB/s against a fresh-boot {b:.1} GB/s ({:.0}%)", v / b * 100.0));
                }
            }
        }
    }
    BenchRecord { at_ms, boot_id, ctx_ms: s.ctx_ms, sync_us: s.sync_us, dtod_gbps: s.dtod_gbps, htod_gbps: s.htod_gbps, bad }
}

/// What one probe found: the findings, its numbers, and the benchmark that now counts (a new one, or the last one if
/// the host has not rebooted since).
pub fn assess(prev: &HostState, outcome: &Outcome, now_ms: i64) -> (Vec<Finding>, Option<Metrics>, Option<BenchRecord>, bool) {
    let r = match outcome {
        Outcome::Failed(reason) => {
            let mut f = vec![finding("probe", format!("the probe failed: {reason}"))];
            if let Some(b) = prev.bench.as_ref().filter(|b| !b.bad.is_empty()) {
                f.push(finding("bench", format!("benchmark at {}: {}", clock(b.at_ms), b.bad.join("; "))));
            }
            return (f, None, prev.bench.clone(), false);
        }
        Outcome::Report(r) => r,
    };
    let mut out = Vec::new();
    let base = &prev.baseline;
    if r.stuck_probe_procs > 0 {
        out.push(finding("stuck", format!("{} process(es) from earlier probes are still stuck, so no new GPU call was made", r.stuck_probe_procs)));
    }
    let nvidia_smi_ms = judge_latency("nvidia-smi", "nvidia_smi", r.nvidia_smi.as_ref(), median(&base.nvidia_smi_ms), NVSMI_SLOW_FLOOR_MS, &mut out);
    let cuda_init_ms = judge_latency("CUDA init", "cuda_init", r.cuda_init.as_ref(), median(&base.cuda_init_ms), CUINIT_SLOW_FLOOR_MS, &mut out);
    if !r.hung_nvidia_smi.is_empty() {
        let oldest = r.hung_nvidia_smi.iter().copied().fold(0.0, f64::max);
        out.push(finding("stuck", format!("{} nvidia-smi process(es) stuck in D state, the oldest for {oldest:.0} s", r.hung_nvidia_smi.len())));
    }
    let mut hang = Vec::new();
    let mut noise = 0;
    match &r.dmesg {
        Some(d) if d.ok => {
            hang = hang_lines(&d.lines, r.uptime_s);
            noise = d.noise;
            if let Some(first) = hang.last() {
                out.push(finding("dmesg", format!("{} dmesg hang line(s) in the last hour, the latest: {first}", hang.len())));
            }
        }
        Some(d) => out.push(finding(
            "dmesg",
            if d.timed_out { "dmesg did not answer in time".to_string() } else { format!("dmesg could not be read: {}", d.error.as_deref().unwrap_or("no reason given")) },
        )),
        None => out.push(finding("dmesg", "dmesg: no result".into())),
    }
    let ran = r.bench.as_ref().filter(|b| b.skipped.is_none());
    let bench = match ran {
        Some(b) => Some(judge_bench(b, base, now_ms, r.boot_id.clone())),
        None => prev.bench.clone().filter(|b| b.boot_id.is_some() && b.boot_id == r.boot_id),
    };
    if let Some(b) = bench.as_ref().filter(|b| !b.bad.is_empty()) {
        out.push(finding("bench", format!("benchmark at {}: {}", clock(b.at_ms), b.bad.join("; "))));
    }
    let metrics = Metrics { nvidia_smi_ms, cuda_init_ms, hang_lines_1h: hang.len() as u32, hung_nvidia_smi: r.hung_nvidia_smi.len() as u32, dmesg_noise: noise };
    (out, Some(metrics), bench, ran.is_some())
}

/// One probe's effect on a host's state, and the episode change it makes, if any. Pure.
pub fn step(host: &str, prev: &HostState, outcome: &Outcome, now_ms: i64) -> (HostState, Option<Transition>) {
    let (findings, metrics, bench, bench_ran) = assess(prev, outcome, now_ms);
    let mut next = prev.clone();
    if prev.checked_ms > 0 && now_ms - prev.checked_ms > MAX_GAP_MINS * MIN_MS {
        next.bad_streak = 0;
        next.good_streak = 0;
        next.streak_findings.clear();
    }
    let bad = !findings.is_empty();
    if bad {
        next.bad_streak += 1;
        next.good_streak = 0;
        for f in &findings {
            next.streak_findings.retain(|g| g.signal != f.signal);
            next.streak_findings.push(f.clone());
        }
    } else {
        next.good_streak += 1;
        next.bad_streak = 0;
        if next.status == "ok" {
            next.streak_findings.clear();
        }
    }
    next.checked_ms = now_ms;
    next.findings = findings;
    next.bench = bench;
    if bench_ran {
        next.bench_ran_ms = now_ms;
    }
    let report = match outcome {
        Outcome::Report(r) => Some(r),
        Outcome::Failed(_) => None,
    };
    if let Some(r) = report {
        next.metrics = metrics.clone();
        next.boot_id = r.boot_id.clone().or(next.boot_id);
        next.uptime_s = Some(r.uptime_s);
    }
    let mut change = None;
    if prev.status == "ok" && next.bad_streak >= ENTER_AFTER {
        next.status = "degraded".into();
        next.since_ms = now_ms;
        change = Some((Change::Degraded, now_ms, None, None));
        next.episode_boot = next.boot_id.clone();
    } else if prev.status == "degraded" && next.good_streak >= CLEAR_AFTER {
        let rebooted = prev.episode_boot.clone().filter(|b| next.boot_id.as_ref() != Some(b));
        change = Some((Change::Recovered, prev.since_ms, prev.alerted_peer.clone(), rebooted));
        next.status = "ok".into();
        next.since_ms = 0;
        next.alerted_peer = None;
        next.episode_boot = None;
        next.streak_findings.clear();
    }
    // A clean probe early in a boot, on a healthy host, adds to the fresh-boot baseline.
    if let (Some(r), Some(m)) = (report, metrics.as_ref()) {
        if !bad && next.status == "ok" && r.uptime_s <= FRESH_BOOT_HOURS * 3600.0 {
            keep_last(&mut next.baseline.nvidia_smi_ms, m.nvidia_smi_ms);
            keep_last(&mut next.baseline.cuda_init_ms, m.cuda_init_ms);
            if bench_ran {
                if let Some(b) = next.bench.clone().filter(|b| b.bad.is_empty()) {
                    keep_last(&mut next.baseline.sync_us, b.sync_us);
                    keep_last(&mut next.baseline.dtod_gbps, b.dtod_gbps);
                    keep_last(&mut next.baseline.htod_gbps, b.htod_gbps);
                }
            }
        }
    }
    let transition = change.map(|(change, episode_since_ms, alerted_peer, rebooted_from)| Transition {
        host: host.to_string(),
        change,
        state: next.clone(),
        episode_since_ms,
        alerted_peer,
        rebooted_from,
    });
    (next, transition)
}

// ---------------------------------------------------------------------------------------------------------------
// When to probe, and the benchmark's lock.

/// The configured hosts to probe: `(host, its GPU lock if any)`.
pub fn probe_hosts(ws: &Workspace) -> Vec<(String, Option<String>)> {
    ws.config
        .remote_hosts
        .iter()
        .filter(|h| h.health_probe)
        .map(|h| {
            let defined = |l: &str| ws.config.resources.definitions.contains_key(l) || ws.config.resources.order.iter().any(|o| o == l);
            let lock = match &h.gpu_lock {
                Some(l) => Some(l.clone()).filter(|l| defined(l)),
                None => Some(h.host.clone()).filter(|l| defined(l)),
            };
            (h.host.clone(), lock)
        })
        .collect()
}

/// A probe is due `PROBE_EVERY_MINS` after the last one (with 20 s to spare for the loop's own period).
pub fn probe_due(st: &HostState, now_ms: i64) -> bool {
    now_ms - st.checked_ms >= PROBE_EVERY_MINS * MIN_MS - 20_000
}

/// The benchmark is due hourly, after a reboot, and on every probe while the last one is bad.
pub fn bench_due(st: &HostState, now_ms: i64) -> bool {
    match &st.bench {
        None => true,
        Some(b) if !b.bad.is_empty() => true,
        Some(b) if b.boot_id != st.boot_id => true,
        Some(_) => now_ms - st.bench_ran_ms >= BENCH_EVERY_MINS * MIN_MS - 20_000,
    }
}

/// Does any ticket hold or wait for `lock`? Read only.
pub fn lock_in_use(conn: &Connection, lock: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM resource_tickets t, json_each(t.resources_json) j
                        WHERE t.state IN ('held', 'queued') AND j.value = ?1)",
        params![lock],
        |r| r.get::<_, bool>(0),
    )?)
}

/// A lease on the GPU lock, released when dropped.
pub struct Lease {
    conn: Connection,
    pub seq: i64,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let _ = crate::resource::release_ticket(&mut self.conn, self.seq);
    }
}

/// Take `lock` only if nobody holds or waits for it, in one try with no backfill. `Err` says why not.
pub fn try_lease(ws: &Workspace, lock: &str) -> std::result::Result<Lease, String> {
    let mut conn = crate::db::open_workspace_db(ws).map_err(|e| format!("no database: {e}"))?;
    match lock_in_use(&conn, lock) {
        Ok(false) => {}
        Ok(true) => return Err(format!("the {lock} lock is in use")),
        Err(e) => return Err(format!("could not read the {lock} lock: {e}")),
    }
    let meta = crate::resource::TicketMeta { task: Some("host-health-bench"), branch: None, sha: None };
    match crate::resource::acquire_ticket_with_meta(ws, &mut conn, &[lock.to_string()], false, false, 0, Some(BENCH_LEASE_SECS), true, 10, "host-health", "host health benchmark", &meta) {
        Ok(Ok(grant)) => Ok(Lease { conn, seq: grant.ticket_seq }),
        Ok(Err(code)) => Err(format!("the {lock} lock was not granted at once (exit {code})")),
        Err(e) => Err(format!("could not ask for the {lock} lock: {e}")),
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Running the probe.

/// The command run on the host. The script goes as base64, so no quoting can break it.
pub fn remote_command(bench: bool) -> String {
    let b64 = base64::engine::general_purpose::STANDARD.encode(PROBE_PY);
    format!(
        "timeout -k 5 {REMOTE_TIMEOUT_SECS} python3 -I -c 'import base64; exec(base64.b64decode(\"{b64}\"))'{}",
        if bench { " --bench" } else { "" }
    )
}

fn tail(b: &[u8]) -> String {
    let s = String::from_utf8_lossy(b);
    let s = s.trim();
    let cut: String = s.chars().rev().take(200).collect::<Vec<_>>().into_iter().rev().collect();
    if cut.is_empty() { "no output".into() } else { cut.replace('\n', " ") }
}

/// Read the probe's output: the last line that is a JSON object. Anything else is a failed probe.
pub fn parse_output(code: Option<i32>, stdout: &[u8], stderr: &[u8]) -> Outcome {
    let text = String::from_utf8_lossy(stdout);
    let report = text.lines().rev().map(str::trim).find(|l| l.starts_with('{')).and_then(|l| serde_json::from_str::<Report>(l).ok());
    match (report, code) {
        (Some(r), _) => Outcome::Report(r),
        (None, Some(255)) => Outcome::Failed(format!("ssh failed: {}", tail(stderr))),
        (None, Some(124)) | (None, Some(137)) => Outcome::Failed(format!("the probe did not finish on the host in {REMOTE_TIMEOUT_SECS} s")),
        (None, c) => Outcome::Failed(format!("no report (exit {}): {}", c.map(|c| c.to_string()).unwrap_or_else(|| "by signal".into()), tail(stderr))),
    }
}

/// Run the probe on `host` with `ssh` (a program name or path), and wait at most until `deadline`.
pub fn run_probe(ssh: &str, host: &str, bench: bool, deadline: Instant) -> Outcome {
    let mut cmd = Command::new(ssh);
    cmd.args(["-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, &remote_command(bench)])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // SAFETY: only async-signal-safe calls between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return Outcome::Failed(format!("could not start {ssh}: {e}")),
    };
    let pgid = child.id() as i32;
    let waited = deadline.saturating_duration_since(Instant::now()).as_secs();
    match crate::jobs::wait_child_with_output_bounded_inner(child, pgid, deadline, Duration::from_millis(500), Duration::from_millis(50), Some(MAX_OUTPUT), None, true, true) {
        BoundedSshOutcome::Output(o) => parse_output(o.status.code(), &o.stdout, &o.stderr),
        BoundedSshOutcome::TimedOut => Outcome::Failed(format!("no answer over SSH in {waited} s")),
        BoundedSshOutcome::OutputExceeded { stream } => Outcome::Failed(format!("the probe printed more than {} KiB on {stream}", MAX_OUTPUT / 1024)),
        BoundedSshOutcome::SpawnFailed(e) => Outcome::Failed(format!("could not start {ssh}: {e}")),
        BoundedSshOutcome::Interrupted(sig) => Outcome::Failed(format!("interrupted by signal {sig}")),
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Messages.

fn clock(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms).single().map(|t| t.format("%H:%MZ").to_string()).unwrap_or_default()
}

fn iso(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms).single().map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap_or_default()
}

fn span(ms: i64) -> String {
    let mins = (ms / MIN_MS).max(0);
    if mins >= 24 * 60 {
        format!("{} d {} h", mins / (24 * 60), mins / 60 % 24)
    } else if mins >= 60 {
        format!("{} h {} min", mins / 60, mins % 60)
    } else {
        format!("{mins} min")
    }
}

fn numbers(st: &HostState) -> String {
    let m = st.metrics.clone().unwrap_or_default();
    let with_base = |v: Option<f64>, b: Option<f64>| match (v, b) {
        (Some(v), Some(b)) => format!("{} (fresh boot {})", fmt_ms(v), fmt_ms(b)),
        (Some(v), None) => format!("{} (no fresh-boot baseline yet)", fmt_ms(v)),
        (None, _) => "no time".into(),
    };
    let mut s = format!(
        "nvidia-smi {}, CUDA init {}, {} dmesg hang line(s) in the last hour ({} known-noise lines not counted)",
        with_base(m.nvidia_smi_ms, median(&st.baseline.nvidia_smi_ms)),
        with_base(m.cuda_init_ms, median(&st.baseline.cuda_init_ms)),
        m.hang_lines_1h,
        m.dmesg_noise
    );
    if let Some(up) = st.uptime_s {
        s.push_str(&format!(", up {}", span((up * 1000.0) as i64)));
    }
    if let Some(b) = &st.boot_id {
        s.push_str(&format!(", boot {}", b.chars().take(8).collect::<String>()));
    }
    s
}

/// The message for one change, to `peer`.
pub fn message(t: &Transition, peer: &str, now_ms: i64) -> Owed {
    let st = &t.state;
    let (alert, subject, body) = match t.change {
        Change::Degraded => {
            let evidence = st.streak_findings.iter().map(|f| format!("- {}", f.text)).collect::<Vec<_>>().join("\n");
            (
                true,
                format!("Host health degraded: {}", t.host),
                format!(
                    "{host}: degraded. {ENTER_AFTER} probes in a row found trouble.\n\nEvidence:\n{evidence}\n\nLast probe: {}.\n\nNothing is restarted automatically. Jobs on {host} may run slower than usual until someone looks at it.\n\nThe probe runs every {PROBE_EVERY_MINS} min over SSH. Degraded after {ENTER_AFTER} bad probes in a row; clear after {CLEAR_AFTER} clean ones. One alert per episode; a note follows when it clears.",
                    numbers(st),
                    host = t.host
                ),
            )
        }
        Change::Recovered => (
            false,
            format!("Host health recovered: {}", t.host),
            format!(
                "{host}: recovered after {} degraded ({CLEAR_AFTER} clean probes in a row).{} Last probe: {}.",
                span(now_ms - t.episode_since_ms),
                if t.rebooted_from.is_some() { " The host rebooted during the episode." } else { "" },
                numbers(st),
                host = t.host
            ),
        ),
    };
    Owed {
        key: format!("{now_ms}-{}-{}", t.host, if alert { "alert" } else { "clear" }),
        peer: peer.to_string(),
        alert,
        subject,
        body,
        created_ms: now_ms,
        peer_sent: false,
        operator_sent: false,
    }
}

// ---------------------------------------------------------------------------------------------------------------
// One probe of one host, saved and sent.

pub fn load(conn: &Connection) -> Saved {
    get_meta(conn, STATE_KEY).and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default()
}

fn save(conn: &Connection, saved: &Saved) -> Result<()> {
    set_meta(conn, STATE_KEY, &serde_json::to_string(saved)?)
}

/// Apply one probe's outcome to `host`: save the new state and anything owed, then send it. `bench_note` is why a
/// due benchmark did not run, if it did not. Returns the change, if any.
pub fn record(
    ws: &Workspace,
    conn: &Connection,
    host: &str,
    outcome: &Outcome,
    bench_note: Option<String>,
    now_ms: i64,
    send: &mut dyn FnMut(&Outgoing) -> Result<()>,
) -> Result<Option<Transition>> {
    let prev = load(conn);
    let before = prev.hosts.get(host).cloned().unwrap_or_default();
    let (mut st, change) = step(host, &before, outcome, now_ms);
    if bench_note.is_some() || st.bench_ran_ms == now_ms {
        st.bench_note = bench_note;
    }
    let mut next = prev.clone();
    if let Some(t) = &change {
        let peer = match t.change {
            Change::Degraded => cadence::duty_steward(ws, conn),
            Change::Recovered => t.alerted_peer.clone().filter(|p| ws.config.peers.contains_key(p)).unwrap_or_else(|| cadence::duty_steward(ws, conn)),
        };
        if t.change == Change::Degraded {
            st.alerted_peer = Some(peer.clone());
        }
        let owed = message(t, &peer, now_ms);
        append_swarm_log(ws, if owed.alert { "WARN" } else { "INFO" }, SOURCE.log_area, &format!("{}: {}", owed.subject, owed.body.replace('\n', " ")));
        next.outbox.push(owed);
    }
    next.hosts.insert(host.to_string(), st);
    cadence::expire_outbox(ws, &SOURCE, &mut next.outbox, now_ms);
    // Saved before anything is sent: a failed save sends nothing, and the next probe finds the change again.
    if next != prev {
        save(conn, &next)?;
    }
    if cadence::deliver_outbox(ws, &SOURCE, &mut next.outbox, send) {
        if let Err(err) = save(conn, &next) {
            append_swarm_log(ws, "WARN", SOURCE.log_area, &format!("state not saved after sending: {err}"));
        }
    }
    Ok(change)
}

/// One pass: probe each configured host that is due, with the benchmark when it is due and its lock is free.
pub fn tick(ws: &Workspace, conn: &Connection, ssh: &str, send: &mut dyn FnMut(&Outgoing) -> Result<()>) -> Result<Vec<Transition>> {
    let mut changes = Vec::new();
    for (host, lock) in probe_hosts(ws) {
        let st = load(conn).hosts.get(&host).cloned().unwrap_or_default();
        let now_ms = Utc::now().timestamp_millis();
        if !probe_due(&st, now_ms) {
            continue;
        }
        let (lease, note) = match (&lock, bench_due(&st, now_ms)) {
            (_, false) => (None, None),
            (None, true) => (None, Some("no GPU lock is configured for this host".to_string())),
            (Some(l), true) => match try_lease(ws, l) {
                Ok(lease) => (Some(lease), None),
                Err(why) => (None, Some(why)),
            },
        };
        let outcome = run_probe(ssh, &host, lease.is_some(), Instant::now() + SSH_WAIT);
        drop(lease);
        let note = note.or_else(|| match &outcome {
            Outcome::Report(r) => r.bench.as_ref().and_then(|b| b.skipped.clone()),
            Outcome::Failed(_) => None,
        });
        if let Some(t) = record(ws, conn, &host, &outcome, note, Utc::now().timestamp_millis(), send)? {
            changes.push(t);
        }
    }
    Ok(changes)
}

/// The serve thread: a pass every 20 s until `stop`.
pub fn run_loop(ws: &Workspace, stop: &AtomicBool) {
    let ssh = std::env::var("PEERSWARM_SSH").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "ssh".into());
    while !stop.load(Ordering::Relaxed) {
        match crate::db::open_workspace_db(ws) {
            Ok(conn) => {
                if let Err(err) = tick(ws, &conn, &ssh, &mut |c| cadence::send_copy(ws, &conn, c)) {
                    append_swarm_log(ws, "WARN", SOURCE.log_area, &format!("pass failed: {err}"));
                }
            }
            Err(err) => append_swarm_log(ws, "WARN", SOURCE.log_area, &format!("no database: {err}")),
        }
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(20) && !stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// The page's view.

#[derive(Debug, Clone, Serialize)]
pub struct BenchView {
    pub at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ctx_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_us: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dtod_gbps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub htod_gbps: Option<f64>,
    /// Why it counts as bad; empty when it passed.
    pub bad: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BaselineView {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nvidia_smi_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cuda_init_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_us: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dtod_gbps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub htod_gbps: Option<f64>,
    /// Values from clean fresh-boot probes behind each median, at most `BASELINE_KEEP`.
    pub samples: usize,
}

/// The `host_health` object on a `host_telemetry` entry.
#[derive(Debug, Clone, Serialize)]
pub struct HealthView {
    pub checked_at: String,
    /// When the episode started (RFC 3339). Absent while ok.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    /// While degraded: the evidence of the episode so far. Otherwise: what the last probe found (one bad probe is not
    /// an episode yet).
    pub evidence: Vec<String>,
    pub metrics: Metrics,
    pub baseline: BaselineView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bench: Option<BenchView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bench_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub boot_id: Option<String>,
    pub probe_every_mins: i64,
}

/// A host's status and view, as the page gets them.
pub fn view(st: &HostState, now_ms: i64) -> (String, HealthView) {
    let status = if st.status == "ok" && now_ms - st.checked_ms > STALE_AFTER_MINS * MIN_MS { "stale".to_string() } else { st.status.clone() };
    let evidence = if st.status == "degraded" { &st.streak_findings } else { &st.findings };
    let b = &st.baseline;
    let v = HealthView {
        checked_at: iso(st.checked_ms),
        since: (st.status != "ok").then(|| iso(st.since_ms)),
        evidence: evidence.iter().map(|f| f.text.clone()).collect(),
        metrics: st.metrics.clone().unwrap_or_default(),
        baseline: BaselineView {
            nvidia_smi_ms: median(&b.nvidia_smi_ms),
            cuda_init_ms: median(&b.cuda_init_ms),
            sync_us: median(&b.sync_us),
            dtod_gbps: median(&b.dtod_gbps),
            htod_gbps: median(&b.htod_gbps),
            samples: b.nvidia_smi_ms.len().max(b.cuda_init_ms.len()),
        },
        bench: st.bench.as_ref().map(|r| BenchView { at: iso(r.at_ms), ctx_ms: r.ctx_ms, sync_us: r.sync_us, dtod_gbps: r.dtod_gbps, htod_gbps: r.htod_gbps, bad: r.bad.clone() }),
        bench_note: st.bench_note.clone(),
        uptime_s: st.uptime_s,
        boot_id: st.boot_id.clone(),
        probe_every_mins: PROBE_EVERY_MINS,
    };
    (status, v)
}

/// Put `host_health_status` and `host_health` on each probed host's entry. A probed host with no entry gets one with
/// no numbers, so its status is never dropped.
pub fn annotate(ws: &Workspace, conn: &Connection, mut hosts: Vec<ExternalHostTelemetry>) -> Vec<ExternalHostTelemetry> {
    let probed = probe_hosts(ws);
    if probed.is_empty() {
        return hosts;
    }
    let saved = load(conn);
    let now_ms = Utc::now().timestamp_millis();
    let mut added = false;
    for (host, _) in probed {
        let Some(st) = saved.hosts.get(&host).filter(|s| s.checked_ms > 0) else { continue };
        let (status, v) = view(st, now_ms);
        if let Some(entry) = hosts.iter_mut().find(|e| e.host == host) {
            entry.host_health_status = Some(status);
            entry.host_health = Some(v);
        } else {
            hosts.push(ExternalHostTelemetry {
                host,
                cpu_pct: None,
                ram_available_gib: None,
                ram_total_gib: None,
                disks: Vec::new(),
                updated_ts_ms: st.checked_ms,
                telemetry_status: None,
                telemetry_cadence: None,
                host_health_status: Some(status),
                host_health: Some(v),
            });
            added = true;
        }
    }
    if added {
        hosts.sort_by(|a, b| a.host.cmp(&b.host));
    }
    hosts
}

#[cfg(test)]
#[path = "host_health_tests.rs"]
mod tests;
