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
//! host over SSH every `PROBE_EVERY_MINS`, with hard time limits on the host and here, up to `MAX_PARALLEL` hosts at a
//! time (so slow hosts never stretch the gap between one host's probes). The host needs `python3` and `timeout` on the
//! SSH account's PATH. Only measured GPU signals make a probe **bad** (each one is a finding, with its numbers):
//!
//! - nvidia-smi or CUDA init (`cuInit` through libcuda) fails, does not answer in 20 s, or takes longer than
//!   `SLOW_X` times its fresh-boot baseline (and at least `NVSMI_SLOW_FLOOR_MS` / `CUINIT_SLOW_FLOOR_MS`);
//! - an nvidia-smi process has been stuck in D state for 10 s or more, or a child of an earlier probe (an nvidia-smi
//!   or CUDA init of ours) is still alive;
//! - the benchmark (below) failed, or its sync round trip took more than `BENCH_SYNC_SLOW_X` times the fresh-boot
//!   value, or a copy ran at under `BENCH_BW_LOW_X` of it. A bad benchmark counts until a newer one passes or the
//!   host reboots, and it is retried on every probe while the lock is free;
//! - the probe did not finish in time (on the host, or over SSH): those time limits cover the GPU calls above.
//!
//! **dmesg is context only** (TJ, 2026-12-12): hang lines in the last hour (`wait_for_completion`, `blocked for more
//! than N seconds`, lockups, RCU stalls, dxg time-outs, Xid; known noise never counts) are counted in
//! `metrics.hang_lines_1h`, with the latest in `metrics.hang_latest`, and quoted in an alert that a GPU signal
//! started. They never make a probe bad: dxg `wait_for_completion` lines also show up on a healthy maxq whenever
//! builds run there. A dmesg that cannot be read is listed in `metrics.unavailable`.
//!
//! A probe with no answer about the GPU at all (no SSH connection, no report) is **unknown**: it is shown, but it
//! counts neither way, so it neither starts nor ends an episode.
//!
//! **Benchmark**: at most every `BENCH_EVERY_MINS`, and only when the host's GPU lock (`gpu_lock`, default the lock
//! named like the host) has no holder and nothing queued. It asks the normal resource queue for every slot of the
//! lock in one try with no backfill; the queue grants that in one transaction only when no slot is held and no earlier
//! ticket waits, so it never takes a GPU from a job or jumps a queued one. The script runs it only on CUDA device 0,
//! and only if nvidia-smi shows that same GPU (matched by UUID) at most 10% busy with at most 4 GiB in use; a use or
//! memory value nvidia-smi does not report means not known to be idle, so no benchmark. The lock
//! is released once the report counts no benchmark process left on the host; if that is not confirmed (SSH failed or
//! timed out, or a process survived its kill), the lease is kept and `--bench-check` runs every pass until none is
//! left, for at most `BENCH_HOLD_MAX`. That check is the host's only SSH call while the lease is held, and when the
//! host's probe is due it stands in for it (a process still alive, or no answer, is a bad probe). A serve restart
//! drops such a lease (its ticket dies with the process). It measures a small memset plus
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
    /// nvidia-smi: every GPU it lists.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<GpuRow>,
    /// CUDA init and the benchmark: CUDA device 0's UUID.
    #[serde(default)]
    pub uuid: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GpuRow {
    pub uuid: String,
    #[serde(default)]
    pub util_pct: Option<f64>,
    #[serde(default)]
    pub mem_used_mib: Option<f64>,
    #[serde(default)]
    pub mem_total_mib: Option<f64>,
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
    /// After a benchmark (or with `--bench-check`): benchmark processes still alive on the host.
    #[serde(default)]
    pub bench_alive: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Report(Report),
    /// No answer in time (or a benchmark process still alive): the reason. Counts as a bad probe.
    Failed(String),
    /// No answer about the GPU at all (no SSH connection, no report): the reason. Counts neither way.
    Unknown(String),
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
    /// Checks that gave no answer (a restricted or stuck dmesg): context, neither healthy nor degraded evidence.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable: Vec<String>,
    /// The latest dmesg hang lines of the last hour (at most 3), as context. They never count as evidence.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hang_latest: Vec<String>,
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
    /// Why the last probe gave no answer about the GPU, if it gave none (counted neither way).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unknown: Option<String>,
    /// When the last probe of any kind finished (unix ms): the schedule, so an unknown probe is not retried at once.
    #[serde(default)]
    pub tried_ms: i64,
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
            unknown: None,
            tried_ms: 0,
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
        Outcome::Unknown(_) => return (Vec::new(), None, prev.bench.clone(), false),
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
    let mut unavailable = Vec::new();
    match &r.dmesg {
        Some(d) if d.ok => {
            hang = hang_lines(&d.lines, r.uptime_s);
            noise = d.noise;
        }
        // dmesg is context only, so a dmesg that does not answer is too.
        Some(d) if d.timed_out => unavailable.push("dmesg did not answer in time".to_string()),
        Some(d) => unavailable.push(format!("dmesg could not be read, so hang lines are not checked: {}", d.error.as_deref().unwrap_or("no reason given"))),
        None => unavailable.push("dmesg: no result".into()),
    }
    let ran = r.bench.as_ref().filter(|b| b.skipped.is_none());
    let bench = match ran {
        Some(b) => Some(judge_bench(b, base, now_ms, r.boot_id.clone())),
        None => prev.bench.clone().filter(|b| b.boot_id.is_some() && b.boot_id == r.boot_id),
    };
    if let Some(b) = bench.as_ref().filter(|b| !b.bad.is_empty()) {
        out.push(finding("bench", format!("benchmark at {}: {}", clock(b.at_ms), b.bad.join("; "))));
    }
    if r.bench.as_ref().is_some_and(|b| b.skipped.is_none()) && r.bench_alive.unwrap_or(1) > 0 {
        out.push(finding("bench", format!("{} benchmark process(es) still alive on the host after the benchmark", r.bench_alive.map(|n| n.to_string()).unwrap_or_else(|| "unknown".into()))));
    }
    let hang_latest = hang.iter().rev().take(3).rev().cloned().collect();
    let metrics = Metrics { nvidia_smi_ms, cuda_init_ms, hang_lines_1h: hang.len() as u32, hung_nvidia_smi: r.hung_nvidia_smi.len() as u32, dmesg_noise: noise, unavailable, hang_latest };
    (out, Some(metrics), bench, ran.is_some())
}

/// One probe's result as `peerswarm host-health --probe` prints it: `unknown` (no answer about the GPU), `bad` (a
/// finding) or `clean`.
pub fn verdict(outcome: &Outcome, findings: &[Finding]) -> &'static str {
    match outcome {
        Outcome::Unknown(_) => "unknown",
        _ if !findings.is_empty() => "bad",
        _ => "clean",
    }
}

/// One probe's effect on a host's state, and the episode change it makes, if any. Pure.
pub fn step(host: &str, prev: &HostState, outcome: &Outcome, now_ms: i64) -> (HostState, Option<Transition>) {
    if let Outcome::Unknown(why) = outcome {
        // No answer about the GPU: shown, but no streak moves, so it neither starts nor ends an episode. The gap rule
        // still applies to the next real answer, measured from the last real answer.
        let mut next = prev.clone();
        next.unknown = Some(why.clone());
        next.tried_ms = now_ms;
        return (next, None);
    }
    let (findings, metrics, bench, bench_ran) = assess(prev, outcome, now_ms);
    let mut next = prev.clone();
    next.unknown = None;
    next.tried_ms = now_ms;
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
        Outcome::Failed(_) | Outcome::Unknown(_) => None,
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
    now_ms - st.checked_ms.max(st.tried_ms) >= PROBE_EVERY_MINS * MIN_MS - 20_000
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

/// Take `lock` only if nobody holds or waits for it. `Err` says why not. The read first only saves a ticket row
/// when the lock is plainly busy; `grant_exclusive` is what makes it safe.
pub fn try_lease(ws: &Workspace, lock: &str) -> std::result::Result<Lease, String> {
    let conn = crate::db::open_workspace_db(ws).map_err(|e| format!("no database: {e}"))?;
    match lock_in_use(&conn, lock) {
        Ok(false) => {}
        Ok(true) => return Err(format!("the {lock} lock is in use")),
        Err(e) => return Err(format!("could not read the {lock} lock: {e}")),
    }
    grant_exclusive(ws, conn, lock)
}

/// Ask the resource queue for every slot of `lock` in one try, with no backfill. The queue grants that in one
/// transaction only when no slot is held and no earlier ticket waits for the lock, so whatever happens between any
/// earlier read and this call, a job's GPU is never taken and no waiting job is passed.
pub fn grant_exclusive(ws: &Workspace, mut conn: Connection, lock: &str) -> std::result::Result<Lease, String> {
    let meta = crate::resource::TicketMeta { task: Some("host-health-bench"), branch: None, sha: None };
    match crate::resource::acquire_ticket_with_meta(ws, &mut conn, &[lock.to_string()], true, false, 0, Some(BENCH_LEASE_SECS), true, 10, "host-health", "host health benchmark", &meta) {
        Ok(Ok(grant)) => Ok(Lease { conn, seq: grant.ticket_seq }),
        Ok(Err(code)) => Err(format!("the {lock} lock was not granted at once (exit {code})")),
        Err(e) => Err(format!("could not ask for the {lock} lock: {e}")),
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Running the probe.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Probe,
    /// The probe and the benchmark (the caller holds the GPU lock).
    Bench,
    /// Only count benchmark processes still alive.
    BenchCheck,
}

/// The command run on the host. The script goes as base64, so no quoting can break it.
pub fn remote_command(mode: Mode) -> String {
    let b64 = base64::engine::general_purpose::STANDARD.encode(PROBE_PY);
    format!(
        "timeout -k 5 {REMOTE_TIMEOUT_SECS} python3 -I -c 'import base64; exec(base64.b64decode(\"{b64}\"))'{}",
        match mode {
            Mode::Probe => "",
            Mode::Bench => " --bench",
            Mode::BenchCheck => " --bench-check",
        }
    )
}

/// Did this probe leave no benchmark process on the host? Only a report that counted none says so.
pub fn bench_done(outcome: &Outcome) -> bool {
    matches!(outcome, Outcome::Report(r) if r.bench_alive == Some(0))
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
        (None, Some(255)) => Outcome::Unknown(format!("ssh failed: {}", tail(stderr))),
        (None, Some(124)) | (None, Some(137)) => Outcome::Failed(format!("the probe did not finish on the host in {REMOTE_TIMEOUT_SECS} s")),
        (None, c) => Outcome::Unknown(format!("no report (exit {}): {}", c.map(|c| c.to_string()).unwrap_or_else(|| "by signal".into()), tail(stderr))),
    }
}

/// Run the probe on `host` with `ssh` (a program name or path), and wait at most until `deadline`.
pub fn run_probe(ssh: &str, host: &str, mode: Mode, deadline: Instant) -> Outcome {
    let mut cmd = Command::new(ssh);
    cmd.args(["-n", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, &remote_command(mode)])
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
        Err(e) => return Outcome::Unknown(format!("could not start {ssh}: {e}")),
    };
    let pgid = child.id() as i32;
    let waited = deadline.saturating_duration_since(Instant::now()).as_secs();
    match crate::jobs::wait_child_with_output_bounded_inner(child, pgid, deadline, Duration::from_millis(500), Duration::from_millis(50), Some(MAX_OUTPUT), None, true, true) {
        BoundedSshOutcome::Output(o) => parse_output(o.status.code(), &o.stdout, &o.stderr),
        BoundedSshOutcome::TimedOut => Outcome::Failed(format!("no answer over SSH in {waited} s")),
        BoundedSshOutcome::OutputExceeded { stream } => Outcome::Unknown(format!("the probe printed more than {} KiB on {stream}", MAX_OUTPUT / 1024)),
        BoundedSshOutcome::SpawnFailed(e) => Outcome::Unknown(format!("could not start {ssh}: {e}")),
        BoundedSshOutcome::Interrupted(sig) => Outcome::Unknown(format!("interrupted by signal {sig}")),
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
        "nvidia-smi {}, CUDA init {}, {} dmesg hang line(s) in the last hour (context only; {} known-noise lines left out)",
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
            let m = st.metrics.clone().unwrap_or_default();
            let context = if m.hang_latest.is_empty() {
                String::new()
            } else {
                format!(
                    "\n\nContext, not counted: {} dmesg hang line(s) in the last hour, the latest:\n{}",
                    m.hang_lines_1h,
                    m.hang_latest.iter().map(|l| format!("  {l}")).collect::<Vec<_>>().join("\n")
                )
            };
            (
                true,
                format!("Host health degraded: {}", t.host),
                format!(
                    "{host}: degraded. {ENTER_AFTER} probes in a row found trouble.\n\nEvidence:\n{evidence}{context}\n\nLast probe: {}.\n\nNothing is restarted automatically. Jobs on {host} may run slower than usual until someone looks at it.\n\nThe probe runs every {PROBE_EVERY_MINS} min over SSH. Degraded after {ENTER_AFTER} bad probes in a row; clear after {CLEAR_AFTER} clean ones. One alert per episode; a note follows when it clears.",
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

/// A GPU lease kept after a benchmark whose end was not confirmed (the SSH call failed or timed out, or the report
/// counted a benchmark process still alive). It is released once a `--bench-check` counts none, or after
/// `BENCH_HOLD_MAX`, whichever comes first.
pub struct Held {
    pub lease: Lease,
    pub lock: String,
    pub since: Instant,
}

/// How long a lease is kept waiting for a benchmark's end to be confirmed.
pub const BENCH_HOLD_MAX: Duration = Duration::from_secs(30 * 60);
/// Probes run at the same time, at most.
pub const MAX_PARALLEL: usize = 8;
const CHECK_WAIT: Duration = Duration::from_secs(30);

/// Run `jobs` (host, mode) over SSH, at most `MAX_PARALLEL` at a time. Nothing here touches the database.
fn run_all(ssh: &str, jobs: &[(String, Mode)]) -> Vec<Outcome> {
    let mut out = Vec::with_capacity(jobs.len());
    for chunk in jobs.chunks(MAX_PARALLEL) {
        let got: Vec<Outcome> = std::thread::scope(|sc| {
            let handles: Vec<_> = chunk
                .iter()
                .map(|(host, mode)| {
                    let wait = if *mode == Mode::BenchCheck { CHECK_WAIT } else { SSH_WAIT };
                    sc.spawn(move || run_probe(ssh, host, *mode, Instant::now() + wait))
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Outcome::Unknown("the probe thread panicked".into()))).collect()
        });
        out.extend(got);
    }
    out
}

/// One pass: check held leases, and probe each configured host that is due (with the benchmark when it is due and
/// its lock is free), all at the same time up to `MAX_PARALLEL`. States are then saved one host at a time.
pub fn tick(ws: &Workspace, conn: &Connection, ssh: &str, held: &mut BTreeMap<String, Held>, send: &mut dyn FnMut(&Outgoing) -> Result<()>) -> Result<Vec<Transition>> {
    let now_ms = Utc::now().timestamp_millis();
    let saved = load(conn);
    let mut jobs: Vec<(String, Mode)> = held.keys().map(|h| (h.clone(), Mode::BenchCheck)).collect();
    let mut leases: BTreeMap<String, Lease> = BTreeMap::new();
    let mut notes: BTreeMap<String, String> = BTreeMap::new();
    for (host, lock) in probe_hosts(ws) {
        let st = saved.hosts.get(&host).cloned().unwrap_or_default();
        if !probe_due(&st, now_ms) {
            continue;
        }
        // A host whose benchmark end is not confirmed gets only its `--bench-check` (one SSH call, and no GPU call while
        // a benchmark process may be alive); that check stands in for its due probe below.
        if held.contains_key(&host) {
            continue;
        }
        let mut mode = Mode::Probe;
        if bench_due(&st, now_ms) {
            match &lock {
                None => {
                    notes.insert(host.clone(), "no GPU lock is configured for this host".into());
                }
                Some(l) => match try_lease(ws, l) {
                    Ok(lease) => {
                        leases.insert(host.clone(), lease);
                        mode = Mode::Bench;
                    }
                    Err(why) => {
                        notes.insert(host.clone(), why);
                    }
                },
            }
        }
        jobs.push((host, mode));
    }
    let outcomes = run_all(ssh, &jobs);
    let mut changes = Vec::new();
    for ((host, mode), outcome) in jobs.iter().zip(outcomes) {
        if *mode == Mode::BenchCheck {
            let Some(h) = held.get(host) else { continue };
            let lock = h.lock.clone();
            if bench_done(&outcome) {
                append_swarm_log(ws, "INFO", SOURCE.log_area, &format!("{host}: no benchmark process left; released the {lock} lock"));
                held.remove(host);
                continue; // The next pass probes it as usual.
            }
            if h.since.elapsed() >= BENCH_HOLD_MAX {
                append_swarm_log(ws, "WARN", SOURCE.log_area, &format!("{host}: benchmark end still not confirmed after {} min; released the {lock} lock anyway", BENCH_HOLD_MAX.as_secs() / 60));
                held.remove(host);
            }
            // When the host's probe is due, the check is its probe: a benchmark process still alive, or no answer, is a
            // bad probe (it fails closed), so an episode can start while the lock is held.
            let due = probe_hosts(ws).iter().any(|(h, _)| h == host) && probe_due(&saved.hosts.get(host).cloned().unwrap_or_default(), now_ms);
            if due {
                let stand_in = match outcome {
                    Outcome::Report(r) => Outcome::Failed(format!(
                        "{} benchmark process(es) from the last benchmark still alive, so no GPU call was made",
                        r.bench_alive.map(|n| n.to_string()).unwrap_or_else(|| "an unknown number of".into())
                    )),
                    failed => failed,
                };
                let note = Some(format!("the {lock} lock is held until no benchmark process is left on the host"));
                if let Some(t) = record(ws, conn, host, &stand_in, note, Utc::now().timestamp_millis(), send)? {
                    changes.push(t);
                }
            }
            continue;
        }
        let mut note = notes.remove(host);
        if let Some(lease) = leases.remove(host) {
            if !bench_done(&outcome) {
                let lock = probe_hosts(ws).into_iter().find(|(h, _)| h == host).and_then(|(_, l)| l).unwrap_or_default();
                append_swarm_log(ws, "WARN", SOURCE.log_area, &format!("{host}: the benchmark's end is not confirmed; keeping the {lock} lock until it is"));
                note = Some(format!("the {lock} lock is held until no benchmark process is left on the host"));
                held.insert(host.clone(), Held { lease, lock, since: Instant::now() });
            }
        }
        let note = note.or_else(|| match &outcome {
            Outcome::Report(r) => r.bench.as_ref().and_then(|b| b.skipped.clone()),
            Outcome::Failed(_) | Outcome::Unknown(_) => None,
        });
        if let Some(t) = record(ws, conn, host, &outcome, note, Utc::now().timestamp_millis(), send)? {
            changes.push(t);
        }
    }
    Ok(changes)
}

/// Wait up to `max` for `host` to have no benchmark process left, checking every 10 s. True when confirmed.
pub fn wait_bench_gone(ssh: &str, host: &str, max: Duration) -> bool {
    let end = Instant::now() + max;
    loop {
        if bench_done(&run_probe(ssh, host, Mode::BenchCheck, Instant::now() + CHECK_WAIT)) {
            return true;
        }
        if Instant::now() + Duration::from_secs(10) >= end {
            return false;
        }
        std::thread::sleep(Duration::from_secs(10));
    }
}

/// The serve thread: a pass every 20 s until `stop`.
pub fn run_loop(ws: &Workspace, stop: &AtomicBool) {
    let ssh = std::env::var("PEERSWARM_SSH").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "ssh".into());
    let mut held = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        match crate::db::open_workspace_db(ws) {
            Ok(conn) => {
                if let Err(err) = tick(ws, &conn, &ssh, &mut held, &mut |c| cadence::send_copy(ws, &conn, c)) {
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
    /// Why the last probe gave no answer about the GPU (counted neither way). Absent when it answered.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unknown: Option<String>,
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
        unknown: st.unknown.clone(),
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
