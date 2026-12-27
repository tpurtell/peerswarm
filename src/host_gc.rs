//! Cleanup on every build host (#585, RFC Revision 4): the Clean up tab of every configured host, the
//! Clean up all hosts batch, the `host_cleanup` snapshot section and the job that runs a cleanup.
//!
//! Requests only queue local jobs (no `--host`, no locks) and read files under `work/data/host-gc/`.
//! One job runs one host, or one conflict group of hosts one after another (the six Sparks), through
//! `peerswarm gc --apply --host <h>[,<h>...] --request <rid>`. Per host it runs the steps in a fixed
//! order (scraps first, build caches after, kache last) and writes one bounded summary. Remote hosts
//! are cleaned by the multi-host engine (`[gc] fleet_command`, CuteAFD `scripts/dev/cache-gc`, #584),
//! run by direct argv; this host also keeps its own `peerswarm gc` kinds. A host in use (one source:
//! `resource exclusive-hosts`) gets no job and no SSH. Build caches (and this host's kache) are only
//! cleared when the request carries `"confirm": "build_caches"`, which only the operator's second press
//! sends; nothing else in PeerSwarm names them.

use crate::config::Workspace;
use crate::gc;
use crate::host_detail::slug;
use crate::models::now_iso;
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

pub type Reply = (u16, Value);
/// Starts a durable job (name, command, max run seconds) and returns its id. Tests pass a fake.
pub type Launch<'a> = &'a mut dyn FnMut(&str, Vec<String>, u64) -> Result<i64>;
/// Which hosts are in use now (`resource exclusive-hosts`), leaving out the given tickets (a
/// run's own lease). Tests pass a fake.
pub type InUse<'a> = &'a mut dyn FnMut(&[i64]) -> Result<InUseMap>;

/// One request at a time looks for a running cleanup and starts one, for a host and for all hosts.
pub static START: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn err(status: u16, code: &str, msg: &str) -> Reply {
    (status, json!({ "error": msg, "code": code }))
}

// ---------- hosts and the in-use source ----------

/// This host's name, as `peerswarm gc` and the Host Detail page use it.
pub fn local_host(ws: &Workspace) -> String {
    gc::check_host(ws, None).unwrap_or_else(|_| "local".into())
}

/// Every configured host: this one, then each `[[remote_hosts]]` entry, in config order.
pub fn fleet_hosts(ws: &Workspace) -> Vec<String> {
    let mut out = vec![local_host(ws)];
    for r in &ws.config.remote_hosts {
        let h = r.host.trim().to_string();
        if !h.is_empty() && !out.contains(&h) && gc::check_host(ws, Some(&h)).is_err() {
            out.push(h);
        }
    }
    out
}

/// The configured host a page or a job names (`None`: unknown). `local` is not a host name here.
pub fn resolve_host(ws: &Workspace, host: &str) -> Option<String> {
    if host == "local" {
        return None;
    }
    if let Ok(name) = gc::check_host(ws, Some(host)) {
        return Some(name);
    }
    fleet_hosts(ws).into_iter().find(|h| h == host)
}

fn is_local(ws: &Workspace, host: &str) -> bool {
    host == local_host(ws)
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct HostUse {
    pub in_use: bool,
    pub reason: Option<String>,
    pub holder: Option<String>,
    /// `conflict_group` of `exclusive-hosts`: hosts that share one are cleaned one after another.
    pub group: Option<String>,
}

pub type InUseMap = BTreeMap<String, HostUse>;

/// `exclusive-hosts`, keyed by the names this module uses (this host by its own name).
pub fn in_use_map(ws: &Workspace, rep: &crate::exclusive_hosts::ExclusiveHostsReport) -> InUseMap {
    let local = local_host(ws);
    rep.hosts
        .values()
        .map(|e| {
            let name = if e.is_local { local.clone() } else { e.host.clone() };
            let unmapped = rep.unmapped_exclusive && !e.in_use;
            let reason = if unmapped { Some(crate::exclusive_hosts::REASON_UNMAPPED_EXCLUSIVE.to_string()) } else { e.reason.clone() };
            (name, HostUse { in_use: e.in_use || rep.unmapped_exclusive, reason, holder: e.holder.clone(), group: e.conflict_group.clone() })
        })
        .collect()
}

/// The live in-use source, through its own connection (it reaps dead tickets like `resource status`).
pub fn live_in_use(ws: &Workspace, ignore_tickets: &[i64]) -> Result<InUseMap> {
    let mut conn = crate::db::open_workspace_db(ws)?;
    let opts = crate::exclusive_hosts::ExclusiveHostsOptions { ignore_tickets: ignore_tickets.to_vec(), ..Default::default() };
    let rep = crate::exclusive_hosts::exclusive_hosts(ws, &mut conn, &opts)?;
    Ok(in_use_map(ws, &rep))
}

/// A host the in-use source does not name is in use: never "free" on a guess.
pub fn use_of(map: &InUseMap, host: &str) -> HostUse {
    map.get(host).cloned().unwrap_or(HostUse { in_use: true, reason: Some("in_use_unknown".into()), holder: None, group: None })
}

// ---------- kinds, steps and time budgets ----------

pub const SCOPES: [&str; 3] = ["scraps", "docker", "build_caches"];
/// This host's own `peerswarm gc` kinds in the scraps scope, in the order its tab lists them.
const NATIVE_SCRAPS: [&str; 4] = ["builds", "worktrees", "task-caches", "tmp"];
/// The engine's directory build-cache stores (kache is evicted per entry, these all or nothing).
pub const DIR_STORES: [&str; 5] = ["sccache", "jit", "cargo-home", "cargo-home-x86_64", "export-cache"];

/// A command line that is this module's: a cleanup with `--request`, another host, or an engine kind.
pub fn wants_cli(ws: &Workspace, host: Option<&str>, kinds: &[String], request: bool) -> bool {
    let remote = host.is_some_and(|h| h.split(',').any(|h| gc::check_host(ws, Some(h)).is_err() && resolve_host(ws, h).is_some()));
    request || remote || kinds.iter().any(|k| k == "scraps" || k == "docker" || k == "build_caches")
}

/// Everything `peerswarm gc` was given, for the #585 cleanup and preview.
#[derive(Debug, Default, Clone)]
pub struct CliArgs {
    pub apply: bool,
    pub plan: bool,
    pub host: Option<String>,
    pub kinds: Vec<String>,
    pub older_than_days: Option<u64>,
    pub older_than_hours: Option<u64>,
    pub actor: Option<String>,
    pub session: Option<String>,
    pub out: Option<PathBuf>,
    pub from_plan: Option<PathBuf>,
    pub plan_out: Option<PathBuf>,
    pub request: Option<String>,
    /// `PEERSWARM_JOB_ID` and `PEERSWARM_JOB_UNIT` of the process.
    pub job_id: Option<String>,
    pub job_unit: Option<String>,
    /// `--allow-busy` (#18543): run while the host is in use, with no host reservation; the
    /// engine's own per-entry guards (live processes, mounts, jobs, units, open PRs, age) decide.
    pub allow_busy: bool,
}

pub enum CliRun {
    Apply(ApplyArgs),
    /// `job`: the preview job the dashboard started; `None` for a preview typed at a terminal.
    Preview { host: String, kinds: Vec<String>, hours: u64, actor: gc::Actor, out: PathBuf, job: Option<i64>, allow_busy: bool },
}

/// The #585 `gc` command checked before anything is read, contacted or written: every argument it
/// does not use is refused, and the ones it binds (hosts, kinds, age, actor, request, this job)
/// must be given explicitly. A dashboard cleanup makes and applies its own preview per step, so a
/// saved plan (`--from-plan`, `--plan-out`) is refused rather than ignored.
pub fn cli_args(ws: &Workspace, a: CliArgs) -> Result<CliRun> {
    let refuse = |what: &str| -> Result<CliRun> { bail!("this cleanup does not take {what}; nothing was run") };
    if a.from_plan.is_some() || a.plan_out.is_some() {
        return refuse("--from-plan or --plan-out (each step makes and applies its own preview)");
    }
    if a.older_than_days.is_some() {
        return refuse("--older-than-days (use --older-than-hours)");
    }
    let hours = a.older_than_hours.context("this cleanup needs --older-than-hours; nothing was run")?;
    if !(gc::MIN_AGE_HOURS..=gc::MAX_AGE_HOURS).contains(&hours) {
        bail!("--older-than-hours must be {} to {}; nothing was run", gc::MIN_AGE_HOURS, gc::MAX_AGE_HOURS);
    }
    let mut hosts: Vec<String> = Vec::new();
    for h in a.host.as_deref().unwrap_or("").split(',').map(str::trim).filter(|h| !h.is_empty()) {
        let c = resolve_host(ws, h).filter(|c| c == h).with_context(|| format!("--host {h}: not a configured host's own name; nothing was run"))?;
        if hosts.contains(&c) {
            bail!("--host names {c} twice; nothing was run");
        }
        hosts.push(c);
    }
    if hosts.is_empty() {
        bail!("this cleanup needs --host <host>[,<host>...]; nothing was run");
    }
    let mut kinds: Vec<String> = Vec::new();
    for k in a.kinds.iter().flat_map(|k| k.split(',')).map(str::trim).filter(|k| !k.is_empty()) {
        if !(SCOPES.contains(&k) || gc::KINDS.contains(&k)) {
            bail!("--kinds {k}: not a cleanup kind; nothing was run");
        }
        if kinds.iter().any(|x| x == k) {
            bail!("--kinds names {k} twice; nothing was run");
        }
        kinds.push(k.to_string());
    }
    if kinds.is_empty() {
        bail!("this cleanup needs --kinds; nothing was run");
    }
    let actor = gc::Actor::new(ws, a.actor.as_deref().context("this cleanup needs --actor; nothing was run")?, a.session)?;
    if !a.apply {
        if a.request.is_some() {
            return refuse("--request without --apply");
        }
        let [host] = hosts.as_slice() else { bail!("a preview takes one --host; nothing was run") };
        let out = a.out.context("this preview needs --out <file>; nothing was run")?;
        let job = match a.job_id.as_deref().map(str::trim).filter(|j| !j.is_empty()) {
            None => None,
            Some(j) => Some(j.parse::<i64>().ok().filter(|j| *j > 0).context("PEERSWARM_JOB_ID is not a job id; nothing was run")?),
        };
        return Ok(CliRun::Preview { host: host.clone(), kinds, hours, actor, out, job, allow_busy: a.allow_busy });
    }
    if a.plan {
        return refuse("--plan with --apply");
    }
    if a.out.is_some() {
        return refuse("--out with --apply (its summaries are under work/data/host-gc)");
    }
    let rid = a.request.context("gc --apply on another host, or with an engine kind, needs --request <id>; nothing was run")?;
    if !(8..=40).contains(&rid.len()) || !rid.chars().all(|c| c.is_ascii_alphanumeric()) {
        bail!("--request must be 8 to 40 letters and digits; nothing was run");
    }
    let job_id = a.job_id.as_deref().map(str::trim).and_then(|j| j.parse::<i64>().ok()).filter(|j| *j > 0)
        .context("this cleanup runs only as the job the dashboard started (PEERSWARM_JOB_ID); nothing was run")?;
    Ok(CliRun::Apply(ApplyArgs { hosts, kinds, older_than_hours: hours, request_id: rid, actor, job_id, unit: a.job_unit.filter(|u| !u.trim().is_empty()), allow_busy: a.allow_busy }))
}

pub fn scope_of(kind: &str) -> &'static str {
    match kind {
        "kache" | "build_caches" => "build_caches",
        "docker" => "docker",
        _ => "scraps",
    }
}

fn label_of(local: bool, kind: &str) -> &'static str {
    match kind {
        "scraps" if local => "Containers and build leftovers",
        "scraps" => "Scraps",
        "docker" => "Docker images and build cache",
        "build_caches" if local => "Other build caches",
        "build_caches" => "Build Caches",
        "builds" => "Stale builds",
        "worktrees" => "Stale worktrees",
        "task-caches" => "Task cache folders",
        "tmp" => "Old scratch",
        "kache" => "Old kache entries",
        _ => "",
    }
}

/// The kinds a host lists, the tab's chips.
#[derive(Debug, Clone)]
pub struct HostKinds {
    pub kinds: Vec<Value>,
    pub keys: Vec<String>,
    /// False until a preview or cleanup has told which engine classes and stores the host has.
    pub probed: bool,
}

impl HostKinds {
    pub fn scopes(&self) -> Vec<&'static str> {
        SCOPES.iter().copied().filter(|s| self.keys.iter().any(|k| scope_of(k) == *s)).collect()
    }
}

fn kind(local: bool, key: &str, stores: Option<Option<Vec<String>>>) -> Value {
    let mut v = json!({ "key": key, "label": label_of(local, key), "scope": scope_of(key), "confirm": scope_of(key) == "build_caches" });
    if let Some(s) = stores {
        v["stores"] = json!(s);
    }
    v
}

pub fn host_kinds(ws: &Workspace, host: &str) -> HostKinds {
    let fleet = !ws.config.gc.fleet_command.trim().is_empty();
    let mut kinds = Vec::new();
    let mut probed = true;
    if is_local(ws, host) {
        if fleet {
            kinds.push(kind(true, "scraps", None));
        }
        for k in NATIVE_SCRAPS {
            kinds.push(kind(true, k, None));
        }
        if fleet {
            kinds.push(kind(true, "docker", None));
        }
        kinds.push(kind(true, "kache", None));
        if fleet {
            let present: Vec<String> = DIR_STORES.iter().filter(|s| ws.caches_dir.join(s).is_dir()).map(|s| s.to_string()).collect();
            kinds.push(kind(true, "build_caches", Some(Some(present))));
        }
    } else if fleet {
        match read_json(&classes_path(ws, host)) {
            Some(c) => {
                let has = |class: &str| c["applicable_classes"].as_array().is_some_and(|a| a.iter().any(|x| x == class));
                let has_docker = has("docker") || c["docker_present"].as_bool() == Some(true);
                let stores: Vec<String> = c["present_build_caches"].as_array().into_iter().flatten().filter_map(|s| s.as_str()).map(|s| cut(s, 64)).take(16).collect();
                if has("scraps") {
                    kinds.push(kind(false, "scraps", None));
                }
                if has_docker {
                    kinds.push(kind(false, "docker", None));
                }
                if has("build-caches") {
                    kinds.push(kind(false, "build_caches", Some(Some(stores))));
                }
            }
            None => {
                probed = false;
                kinds.push(kind(false, "scraps", None));
                kinds.push(kind(false, "docker", None));
                kinds.push(kind(false, "build_caches", Some(None)));
            }
        }
    }
    let keys = kinds.iter().filter_map(|k| k["key"].as_str().map(String::from)).collect();
    HostKinds { kinds, keys, probed }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    pub key: &'static str,
    pub scope: &'static str,
}

/// The steps a cleanup of `kinds` runs on a host, in the only order they may run: scraps first,
/// then docker (after exited containers are gone), then build caches, and on this host kache last
/// (after every worktree and build hardlink is gone).
pub fn steps(local: bool, kinds: &[String]) -> Vec<Step> {
    let has = |k: &str| kinds.iter().any(|x| x == k);
    let mut v = Vec::new();
    if has("scraps") {
        v.push(Step { key: "engine_scraps", scope: "scraps" });
    }
    if local && NATIVE_SCRAPS.iter().any(|k| has(k)) {
        v.push(Step { key: "native_scraps", scope: "scraps" });
    }
    if has("docker") {
        v.push(Step { key: "engine_docker", scope: "docker" });
    }
    if has("build_caches") {
        v.push(Step { key: "engine_build_caches", scope: "build_caches" });
    }
    if local && has("kache") {
        v.push(Step { key: "native_kache", scope: "build_caches" });
    }
    v
}

/// Default timeout passed to the engine for one preview step (`--remote-timeout`).
/// Raised from 300 s to 900 s (#1491) so multi-TiB build caches finish under build/gate IO load.
pub const ENGINE_PLAN_SECS: u64 = 900;
/// Default timeout passed to the engine for one apply step (`--apply-timeout`), matching
/// `cache-gc`'s default 1,800 s budget.
pub const ENGINE_APPLY_SECS: u64 = 1800;
/// Outer watchdog grace above `--remote-timeout` / `--apply-timeout` so `cache-gc` has time for
/// coordinator liveness/PR setup and clean JSON report emission before `peerswarm` stops it.
pub const ENGINE_PLAN_GRACE_SECS: u64 = 120;
pub const ENGINE_APPLY_GRACE_SECS: u64 = 120;
const ENGINE_PLAN_MIN_SECS: u64 = 60;
const ENGINE_PLAN_MAX_SECS: u64 = 7200;
const ENGINE_APPLY_MIN_SECS: u64 = 60;
const ENGINE_APPLY_MAX_SECS: u64 = 14400;
/// One engine run at default budgets: plan (+ grace) + apply (+ grace).
pub const ENGINE_STEP_SECS: u64 =
    ENGINE_PLAN_SECS + ENGINE_PLAN_GRACE_SECS + ENGINE_APPLY_SECS + ENGINE_APPLY_GRACE_SECS;
/// A native step stops between removals at 1,500 s.
pub const NATIVE_STEP_SECS: u64 = 1500;
const RUN_SLACK_SECS: u64 = 300;

/// Effective per-step engine preview timeout (`--remote-timeout`), honoring `[gc] engine_plan_secs`.
pub fn engine_plan_secs(ws: &Workspace) -> u64 {
    ws.config
        .gc
        .engine_plan_secs
        .map(|s| s.clamp(ENGINE_PLAN_MIN_SECS, ENGINE_PLAN_MAX_SECS))
        .unwrap_or(ENGINE_PLAN_SECS)
}

/// Effective per-step engine apply timeout (`--apply-timeout`), honoring `[gc] engine_apply_secs`.
pub fn engine_apply_secs(ws: &Workspace) -> u64 {
    ws.config
        .gc
        .engine_apply_secs
        .map(|s| s.clamp(ENGINE_APPLY_MIN_SECS, ENGINE_APPLY_MAX_SECS))
        .unwrap_or(ENGINE_APPLY_SECS)
}

/// Effective per-step engine budget (plan + grace + apply + grace), honoring `[gc]` overrides.
pub fn engine_step_secs(ws: &Workspace) -> u64 {
    engine_plan_secs(ws)
        .saturating_add(ENGINE_PLAN_GRACE_SECS)
        .saturating_add(engine_apply_secs(ws))
        .saturating_add(ENGINE_APPLY_GRACE_SECS)
}

/// `--max-run` for one host using default budgets: its steps' budgets plus 300 s.
pub fn host_max_run(steps: &[Step]) -> u64 {
    steps.iter().map(|s| if s.key.starts_with("engine_") { ENGINE_STEP_SECS } else { NATIVE_STEP_SECS }).sum::<u64>() + RUN_SLACK_SECS
}

/// `--max-run` for one host's apply job honoring `[gc]` timeout overrides.
pub fn host_max_run_for(ws: &Workspace, steps: &[Step]) -> u64 {
    let eng_step = engine_step_secs(ws);
    steps.iter().map(|s| if s.key.starts_with("engine_") { eng_step } else { NATIVE_STEP_SECS }).sum::<u64>() + RUN_SLACK_SECS
}

/// `--max-run` for one host's preview job honoring `[gc]` timeout overrides.
pub fn preview_max_run_for(ws: &Workspace, steps: &[Step]) -> u64 {
    let eng_plan = engine_plan_secs(ws).saturating_add(ENGINE_PLAN_GRACE_SECS);
    steps.iter().map(|s| if s.key.starts_with("engine_") { eng_plan } else { NATIVE_STEP_SECS }).sum::<u64>() + RUN_SLACK_SECS
}

#[cfg(test)]
thread_local! {
    /// Test-only override for `engine_run`'s outer plan timeout so timeout tests finish quickly.
    pub(crate) static TEST_PLAN_OUTER_TIMEOUT: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}

fn plan_outer_limit(plan_secs: u64) -> Duration {
    #[cfg(test)]
    if let Some(d) = TEST_PLAN_OUTER_TIMEOUT.with(|c| c.get()) {
        return d;
    }
    Duration::from_secs(plan_secs.saturating_add(ENGINE_PLAN_GRACE_SECS))
}

// ---------- the engine command ----------

/// The engine's path, checked: inside the repository, no `..`, no leading `/`, no symlink out of it.
pub fn fleet_program(ws: &Workspace) -> std::result::Result<String, Reply> {
    let unavailable = |why: &str| err(503, "fleet_unavailable", &format!("Fleet cleanup is not configured on this server{why}."));
    let raw = ws.config.gc.fleet_command.trim();
    if raw.is_empty() {
        return Err(unavailable(""));
    }
    let p = Path::new(raw);
    if p.is_absolute() || !p.components().all(|c| matches!(c, Component::Normal(_))) {
        return Err(unavailable(" ([gc] fleet_command must be a path inside the repository)"));
    }
    let root = ws.repo_root.canonicalize().map_err(|_| unavailable(" (the repository root cannot be read)"))?;
    match ws.repo_root.join(p).canonicalize() {
        Ok(full) if full.starts_with(&root) && full.is_file() => Ok(full.display().to_string()),
        Ok(_) => Err(unavailable(" ([gc] fleet_command leads outside the repository or is not a file)")),
        Err(_) => Err(unavailable(" ([gc] fleet_command was not found)")),
    }
}

// ---------- files ----------

fn dir(ws: &Workspace) -> PathBuf {
    ws.work_dir.join("data").join("host-gc")
}
pub fn meta_path(ws: &Workspace, host: &str, rid: &str) -> PathBuf {
    dir(ws).join(format!("{}-apply-{rid}.meta.json", slug(host)))
}
fn progress_path(ws: &Workspace, host: &str, rid: &str) -> PathBuf {
    dir(ws).join(format!("{}-apply-{rid}.progress.json", slug(host)))
}
pub fn summary_path(ws: &Workspace, host: &str, rid: &str) -> PathBuf {
    dir(ws).join(format!("{}-apply-{rid}.json", slug(host)))
}
fn raw_path(ws: &Workspace, host: &str, rid: &str, step: &str) -> PathBuf {
    dir(ws).join(format!("{}-apply-{rid}.raw-{step}.json", slug(host)))
}
fn native_plan_path(ws: &Workspace, host: &str, rid: &str, step: &str) -> PathBuf {
    dir(ws).join(format!("{}-apply-{rid}.{step}.plan", slug(host)))
}
pub fn classes_path(ws: &Workspace, host: &str) -> PathBuf {
    dir(ws).join(format!("{}-classes.json", slug(host)))
}
pub fn plan_path(ws: &Workspace, host: &str) -> PathBuf {
    dir(ws).join(format!("{}-plan.json", slug(host)))
}
fn batch_path(ws: &Workspace, rid: &str) -> PathBuf {
    dir(ws).join(format!("all-{rid}.json"))
}

fn read_json(path: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

fn write_json<T: Serialize>(path: &Path, v: &T) -> Result<()> {
    gc::write_atomic(path, &serde_json::to_vec_pretty(v)?)
}

/// The record of one cleanup of one host, written before its job exists (`state: launching`,
/// `job_id: null`) and again with the job id right after the job is queued.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Meta {
    pub host: String,
    pub request_id: String,
    /// `launching | launched | launch_failed`
    pub state: String,
    pub job_id: Option<i64>,
    pub job_name: String,
    pub kinds: Vec<String>,
    pub scopes: Vec<String>,
    pub older_than_hours: u64,
    pub batch_id: Option<String>,
    pub group: Option<String>,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Who pressed: the job's `--actor` and `--session` must be these, or it refuses to run.
    pub actor: String,
    pub session: Option<String>,
    /// The job's run limit. Once `created_at` plus this (and a margin) has passed, its job has
    /// certainly ended, even when its row cannot be found.
    pub max_run_secs: u64,
    /// Set when `reconcile` recorded what a stopped server left half-written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_at: Option<String>,    /// Launched to run while its host is in use (#18543). Written only when true, so a cleanup that
    /// waits for a free host has the same record as before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_busy: bool,
}

/// The only actor a dashboard cleanup runs as.
pub const UI_ACTOR: &str = "operator-ui";

/// A record file as it is on disk: `Ok(None)` only when it is not there. A file that cannot be
/// read, or is not JSON, is an error: never taken for "no record".
fn read_record(path: &Path) -> Result<Option<Value>> {
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b).map(Some).with_context(|| format!("{name} is not readable JSON")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(anyhow::Error::from(e).context(format!("{name} could not be read"))),
    }
}

/// A host's record of one cleanup: `Ok(None)` only when there is none.
pub fn read_meta(ws: &Workspace, host: &str, rid: &str) -> Result<Option<Meta>> {
    let Some(v) = read_record(&meta_path(ws, host, rid))? else { return Ok(None) };
    let m: Meta = serde_json::from_value(v).with_context(|| format!("the record of cleanup {rid} on {host} is not a cleanup record"))?;
    if m.host != host || m.request_id != rid {
        bail!("the record of cleanup {rid} on {host} names another cleanup");
    }
    Ok(Some(m))
}

#[cfg(test)]
thread_local! {
    /// How many times this thread listed the cleanup records folder (tests count the listings of one request).
    pub(crate) static RECORD_LISTINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The file names in the cleanup records folder, from one listing (none when there is no folder).
fn record_names(ws: &Workspace) -> Result<Vec<String>> {
    #[cfg(test)]
    RECORD_LISTINGS.with(|c| c.set(c.get() + 1));
    let rd = match std::fs::read_dir(dir(ws)) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(anyhow::Error::from(e).context("the cleanup records could not be listed")),
    };
    let mut out = Vec::new();
    for e in rd {
        out.push(e.context("the cleanup records could not be listed")?.file_name().to_string_lossy().into_owned());
    }
    Ok(out)
}

/// The metas of a host among `names`. One that cannot be read makes the whole answer unreadable.
fn metas_in(ws: &Workspace, host: &str, names: &[String]) -> Result<Vec<Meta>> {
    let prefix = format!("{}-apply-", slug(host));
    let mut out = Vec::new();
    for name in names {
        let Some(rid) = name.strip_prefix(&prefix).and_then(|r| r.strip_suffix(".meta.json")) else { continue };
        if rid.is_empty() || !rid.chars().all(|c| c.is_ascii_alphanumeric()) {
            continue;
        }
        if let Some(m) = read_meta(ws, host, rid)? {
            out.push(m);
        }
    }
    Ok(out)
}

/// One listing of the cleanup records folder, shared by every host a request looks at, so a
/// request lists the folder once and reads each host's metas once. A listing that failed makes
/// every host's records unreadable; an unreadable meta makes only its own host's unreadable.
pub struct Records {
    names: std::result::Result<Vec<String>, String>,
}

impl Records {
    pub fn load(ws: &Workspace) -> Records {
        Records { names: record_names(ws).map_err(|e| format!("{e:#}")) }
    }
    fn metas(&self, ws: &Workspace, host: &str) -> Result<Vec<Meta>> {
        match &self.names {
            Ok(names) => metas_in(ws, host, names),
            Err(e) => Err(anyhow::anyhow!("{e}")),
        }
    }
}

/// The newest of `metas`: by when it was made, then by job id (never by file time, which a rewrite moves).
fn newest_of(metas: Vec<Meta>) -> Option<Meta> {
    metas.into_iter().max_by(|a, b| (a.created_at.as_str(), a.job_id, a.request_id.as_str()).cmp(&(b.created_at.as_str(), b.job_id, b.request_id.as_str())))
}

// ---------- jobs ----------

#[derive(Debug, Clone)]
pub struct JobRow {
    pub id: i64,
    pub name: String,
    pub status: String,
    pub started_at: String,
}

impl JobRow {
    fn active(&self) -> bool {
        !matches!(self.status.as_str(), "succeeded" | "failed" | "stopped" | "lost")
    }
}

fn job_from(r: &rusqlite::Row) -> rusqlite::Result<JobRow> {
    Ok(JobRow { id: r.get(0)?, name: r.get(1)?, status: r.get(2)?, started_at: r.get(3)? })
}

/// Job lookups: `Ok(None)` only when the jobs table answered that there is no such job.
fn job_by_id(conn: &Connection, id: i64) -> Result<Option<JobRow>> {
    conn.query_row("SELECT id, name, status, started_at FROM jobs WHERE id = ?1", params![id], job_from).optional().context("the jobs table could not be read")
}

fn job_named(conn: &Connection, name: &str) -> Result<Option<JobRow>> {
    conn.query_row("SELECT id, name, status, started_at FROM jobs WHERE name = ?1 ORDER BY id DESC LIMIT 1", params![name], job_from).optional().context("the jobs table could not be read")
}

/// The job a meta names: by id once its launch was recorded, else by its exact name (a server that
/// stopped between queueing the job and writing its id down).
fn job_for(conn: &Connection, m: &Meta) -> Result<Option<JobRow>> {
    match m.job_id {
        Some(id) => job_by_id(conn, id),
        None => job_named(conn, &m.job_name),
    }
}

fn newest_job_with_prefix(conn: &Connection, prefix: &str) -> Result<Option<JobRow>> {
    conn.query_row(
        "SELECT id, name, status, started_at FROM jobs WHERE substr(name, 1, length(?1)) = ?1 ORDER BY id DESC LIMIT 1",
        params![prefix],
        job_from,
    )
    .optional()
    .context("the jobs table could not be read")
}

// ---------- what a host's newest cleanup is doing ----------

/// One cleanup of one host: its meta (every #585 cleanup has one) and its job. A cleanup from before
/// #585 has only a job named `host-gc-apply-<host>-<rid>`.
#[derive(Debug, Clone)]
pub struct Run {
    pub rid: String,
    pub meta: Option<Meta>,
    pub job: Option<JobRow>,
}

/// The newest cleanup of a host, found the same way for `gc/apply`, `host_cleanup` and the busy
/// check: the newest of its meta files (which also finds it inside a group job) and of its own jobs.
/// `Err` when a record or the jobs table cannot be read: not "no cleanup".
pub fn newest_run(ws: &Workspace, conn: &Connection, host: &str) -> Result<Option<Run>> {
    newest_run_in(ws, conn, host, &Records::load(ws))
}

/// `newest_run` from an earlier listing of the records folder.
fn newest_run_in(ws: &Workspace, conn: &Connection, host: &str, records: &Records) -> Result<Option<Run>> {
    let prefix = format!("host-gc-apply-{}-", slug(host));
    let by_job = match newest_job_with_prefix(conn, &prefix)? {
        Some(j) => {
            let rid = j.name[prefix.len()..].to_string();
            let meta = if !rid.is_empty() && rid.chars().all(|c| c.is_ascii_alphanumeric()) { read_meta(ws, host, &rid)? } else { None };
            Some((meta, j, rid))
        }
        None => None,
    };
    let by_meta = newest_of(records.metas(ws, host)?);
    let meta_run = |m: Meta| -> Result<Run> {
        let job = job_for(conn, &m)?;
        Ok(Run { rid: m.request_id.clone(), meta: Some(m), job })
    };
    Ok(match (by_meta, by_job) {
        (None, None) => None,
        (Some(m), None) => Some(meta_run(m)?),
        (None, Some((meta, j, rid))) => Some(match meta {
            Some(m) => meta_run(m)?,
            None => Run { rid, meta: None, job: Some(j) },
        }),
        (Some(m), Some((jm, j, rid))) => {
            if m.request_id == rid || m.created_at.as_str() >= j.started_at.as_str() {
                Some(meta_run(m)?)
            } else {
                Some(match jm {
                    Some(jm) => meta_run(jm)?,
                    None => Run { rid, meta: None, job: Some(j) },
                })
            }
        }
    })
}

/// A cleanup state that cannot be read: every mutation of the host waits (503).
fn unreadable(host: &str, e: &anyhow::Error) -> Reply {
    err(503, "state_unknown", &cut(&home_rel_text(&format!("The cleanup records of {host} could not be read, so nothing was started: {e:#}")), 200))
}

/// A launching meta with no job after this long was never started (a restart between the two writes).
const LAUNCHING_GRACE_SECS: i64 = 60;

fn secs_since(iso: &str) -> Option<i64> {
    let t = chrono::DateTime::parse_from_rfc3339(iso).ok()?;
    Some((chrono::Utc::now() - t.with_timezone(&chrono::Utc)).num_seconds())
}

/// The state of one cleanup of one host, field for field what `GET gc/apply` returns (RFC 3.2).
#[derive(Debug, Clone)]
pub struct View {
    pub state: &'static str,
    pub job_id: Option<i64>,
    pub request_id: String,
    pub batch_id: Option<String>,
    pub group: Option<String>,
    pub kinds: Option<Vec<String>>,
    pub scopes: Option<Vec<String>>,
    pub older_than_hours: Option<u64>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub result: Option<Value>,
    pub steps: Option<Value>,
    /// A new cleanup of this host must wait: this one is starting, queued or running, or whether
    /// its job still runs cannot be known yet (fail closed, never re-run).
    pub blocking: bool,
}

impl View {
    pub fn to_json(&self, host: &str) -> Value {
        json!({ "host": host, "state": self.state, "job_id": self.job_id, "request_id": self.request_id, "batch_id": self.batch_id,
                "group": self.group, "kinds": self.kinds, "scopes": self.scopes, "older_than_hours": self.older_than_hours,
                "started_at": self.started_at, "finished_at": self.finished_at, "result": self.result, "steps": self.steps })
    }
    pub fn active(&self) -> bool {
        matches!(self.state, "launching" | "queued" | "running")
    }
}

/// A result the summary file holds, when it is one (an object with a `status` string).
fn summary_result(v: &Value) -> Option<Value> {
    let r = v.get("result")?;
    let st = r["status"].as_str()?;
    let mut r = r.clone();
    r["status"] = settled(st, r["removed_total"].as_u64().unwrap_or(0), r["freed_bytes"].as_u64().unwrap_or(0)).into();
    Some(r)
}

pub fn view(ws: &Workspace, run: &Run, host: &str) -> View {
    let Some(m) = &run.meta else { return legacy_view(ws, run, host) };
    let job = run.job.as_ref();
    let job_id = m.job_id.or(job.map(|j| j.id));
    // Evidence counts only when it names this host, this request and this run's job.
    let own = |v: &Value| job_id.is_some() && v["host"] == host && v["request_id"] == run.rid.as_str() && v["job_id"].as_i64() == job_id;
    // A record that cannot be read is not "no record": the state is unknown until it can be.
    let (summary_raw, unread_s) = match read_record(&summary_path(ws, host, &run.rid)) { Ok(v) => (v, false), Err(_) => (None, true) };
    let (progress_raw, unread_p) = match read_record(&progress_path(ws, host, &run.rid)) { Ok(v) => (v, false), Err(_) => (None, true) };
    let unreadable = unread_s || unread_p;
    let foreign = summary_raw.as_ref().is_some_and(|v| !own(v)) || progress_raw.as_ref().is_some_and(|v| !own(v));
    let summary = summary_raw.filter(|v| own(v));
    let progress = progress_raw.filter(|v| own(v));
    let result = summary.as_ref().and_then(summary_result);
    let step_started = progress.as_ref().and_then(|p| p["step_started"].as_str().map(String::from));
    let job_active = job.is_some_and(JobRow::active);
    let over = secs_since(&m.created_at).is_none_or(|s| s > (m.max_run_secs + RUN_SLACK_SECS) as i64);
    let mut uncertain = false;
    let state: &'static str = if unreadable {
        // Not readable: unknown, and it blocks until it can be read (no run limit makes it absent).
        uncertain = true;
        "unknown"
    } else if foreign {
        // A summary or progress of another run under this request: not this run's evidence.
        uncertain = !over;
        "unknown"
    } else if let Some(r) = &result {
        match r["status"].as_str().unwrap_or("") {
            "ok" | "partial_error" | "unreachable" => "ready",
            "skipped" => "skipped",
            "lock_busy" => "busy",
            "error" => "failed",
            _ => "unknown",
        }
    } else if m.state == "launch_failed" {
        "failed"
    } else if let Some(j) = job {
        match (j.active(), step_started.is_some()) {
            (true, true) => "running",
            (true, false) => "queued",
            (false, true) => "unknown",
            (false, false) if m.group.is_some() && j.status != "succeeded" => "not_run",
            (false, false) => "failed",
        }
    } else if m.job_id.is_some() {
        // Its job's row is gone: whether it still runs is not known until its run limit has passed.
        uncertain = !over;
        "unknown"
    } else if secs_since(&m.created_at).is_some_and(|s| s <= LAUNCHING_GRACE_SECS) {
        "launching"
    } else if step_started.is_some() {
        uncertain = !over;
        "unknown"
    } else {
        // No job was ever queued under its name: the launch never happened.
        "failed"
    };
    let steps = result.as_ref().and_then(|r| r.get("steps").cloned()).or_else(|| progress.as_ref().and_then(|p| p.get("steps").cloned()));
    View {
        state,
        job_id,
        request_id: run.rid.clone(),
        batch_id: m.batch_id.clone(),
        group: m.group.clone(),
        kinds: Some(m.kinds.clone()),
        scopes: Some(m.scopes.clone()),
        older_than_hours: Some(m.older_than_hours),
        started_at: summary.as_ref().and_then(|s| s["started_at"].as_str().map(String::from)).or(step_started),
        finished_at: summary.as_ref().and_then(|s| s["finished_at"].as_str().map(String::from)),
        result,
        steps,
        blocking: matches!(state, "launching" | "queued" | "running") || job_active || uncertain,
    }
}

/// A cleanup from before #585: its job, its `ApplyReport` and the preview it removed from.
fn legacy_view(ws: &Workspace, run: &Run, host: &str) -> View {
    let job = run.job.as_ref();
    let raw = read_json(&summary_path(ws, host, &run.rid));
    let state = match (job, &raw) {
        (Some(j), _) if j.active() => "running",
        (Some(j), Some(_)) if j.status == "succeeded" => "ready",
        _ => "failed",
    };
    let plan = read_json(&dir(ws).join(format!("{}-apply-{}.plan", slug(host), run.rid)));
    let kinds: Option<Vec<String>> = plan.as_ref().map(|p| gc::KINDS.iter().filter(|k| p["categories"].get(**k).is_some()).map(|k| k.to_string()).collect());
    let result = raw.filter(|_| state == "ready").map(|r| {
        let removed: Vec<Value> = r["removed"].as_array().cloned().unwrap_or_default();
        let failed: Vec<Value> = r["failed"].as_array().cloned().unwrap_or_default();
        let kept = r["skipped"].as_array().map_or(0, Vec::len);
        let rows: Vec<Row> = removed.iter().map(|x| Row { path: rel_local(ws, x["path"].as_str().unwrap_or("")), bytes: x["bytes"].as_u64().unwrap_or(0), kind: cut(x["kind"].as_str().unwrap_or(""), 32) }).collect();
        let mut out = StepOut { status: if failed.is_empty() { "ok" } else { "partial_error" }.into(), ..Default::default() };
        out.removed_paths = rows.len() as u64;
        out.freed_bytes = rows.iter().map(|x| x.bytes).sum();
        out.kache_freed_bytes = rows.iter().filter(|x| x.kind == "kache").map(|x| x.bytes).sum();
        out.removed = rows;
        out.kept_total = kept as u64;
        out.failed = failed.iter().map(|f| fail_row(&rel_local(ws, f["path"].as_str().unwrap_or("")), f["error"].as_str().unwrap_or(""))).collect();
        compose(&[], &[(Step { key: "native_scraps", scope: "scraps" }, out)], false)
    });
    View {
        state,
        job_id: job.map(|j| j.id),
        request_id: run.rid.clone(),
        batch_id: None,
        group: None,
        kinds,
        scopes: None,
        older_than_hours: plan.as_ref().and_then(|p| p["older_than_hours"].as_u64()),
        started_at: job.map(|j| j.started_at.clone()),
        finished_at: None,
        result,
        steps: None,
        blocking: state == "running",
    }
}

// ---------- bounded rows, reasons and paths ----------

fn cut(s: &str, n: usize) -> String {
    let s = s.trim();
    if s.chars().count() <= n {
        return s.to_string();
    }
    let mut out: String = s.chars().take(n.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn home_rel(p: &str) -> String {
    let home = std::env::var("HOME").unwrap_or_default();
    let tilde = if !home.is_empty() && home != "/" && p.starts_with(&home) && p[home.len()..].starts_with('/') {
        format!("~{}", &p[home.len()..])
    } else if let Some(rest) = p.strip_prefix("/home/").and_then(|r| r.split_once('/')).map(|x| x.1) {
        format!("~/{rest}")
    } else {
        p.to_string()
    };
    cut(&tilde, 200)
}

/// A path on this host, relative to the cache root (or the state folder), else under `~`.
fn rel_local(ws: &Workspace, p: &str) -> String {
    let path = Path::new(p);
    for base in [&ws.caches_dir, &ws.state_dir] {
        if let Ok(r) = path.strip_prefix(base) {
            if !r.as_os_str().is_empty() {
                return cut(&r.display().to_string(), 200);
            }
        }
    }
    home_rel(p)
}

/// The engine's row: its path relative to that host's cache root, or a container by name.
fn engine_path(item: &Value) -> String {
    if item["kind"] == "wip_container" {
        return cut(&format!("container {}", item["target"].as_str().unwrap_or("")), 200);
    }
    match item["rel"].as_str().filter(|r| !r.is_empty() && !r.starts_with('/')) {
        Some(r) => cut(r, 200),
        None => home_rel(item["target"].as_str().unwrap_or("")),
    }
}

fn key_ok(k: &str) -> bool {
    let b = k.as_bytes();
    !b.is_empty() && b.len() <= 64 && b[0].is_ascii_lowercase() && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
}

/// `peerswarm gc`'s own in-use reasons, as keys (anything not in this table is `other`).
fn native_reason_key(r: &str) -> &'static str {
    let table: [(&str, &str); 15] = [
        ("referenced by active job", "active_peerswarm_job"),
        ("referenced by active lease", "active_lease"),
        ("referenced by active", "active_reference"),
        ("referenced by", "db_reference"),
        ("modified ", "within_grace_window"),
        ("hard-protected", "hard_protected"),
        ("active user unit", "active_user_unit"),
        ("overlapping mount", "container_mount"),
        ("head of an open PR", "open_pr_head"),
        ("in use by process", "in_use_by_process"),
        ("not listed as removable in the preview", "not_in_preview"),
        ("kache can free nothing", "nothing_to_free"),
        ("not a git worktree", "not_a_worktree"),
        (gc::REMNANT, "not_a_worktree"),
        ("placement-inputs publications", "publication_pinned"),
    ];
    if r.contains("(fail closed)") {
        return "fail_closed";
    }
    table.iter().find(|(p, _)| r.starts_with(p)).map_or("other", |(_, k)| k)
}

/// The engine's statuses, as the summary says them (its deletion timeout is `unknown`).
fn engine_status(s: &str) -> &'static str {
    match s {
        "ok" => "ok",
        "partial_error" => "partial_error",
        "unreachable" => "unreachable",
        "skipped" => "skipped",
        "lock_busy" => "lock_busy",
        "error" => "error",
        _ => "unknown",
    }
}

/// The engine's skip and lock reasons, in the in-use source's words where they mean the same.
fn engine_reason(s: &str) -> String {
    match s {
        "exclusive_lease_held" => "exclusive_held".into(),
        "exclusive_lease_queued" => "exclusive_queued".into(),
        "serving_lease_held" => "serving_lock_held".into(),
        "serving_lease_queued" => "serving_lock_queued".into(),
        "peerswarm_gc_lock_held" => "gc_lock_held".into(),
        k if key_ok(k) => k.into(),
        _ => "other".into(),
    }
}

#[derive(Debug, Clone, Default, Serialize)]
struct Row {
    path: String,
    bytes: u64,
    kind: String,
}

fn fail_row(path: &str, error: &str) -> Value {
    json!({ "path": cut(path, 200), "error": cut(error, 200) })
}

/// What one step did (or would do, for a preview).
#[derive(Debug, Clone, Default)]
struct StepOut {
    status: String,
    skip_reason: Option<String>,
    removed: Vec<Row>,
    removed_containers: u64,
    removed_paths: u64,
    freed_bytes: u64,
    kache_freed_bytes: u64,
    kept_total: u64,
    kept_by_reason: BTreeMap<String, u64>,
    failed: Vec<Value>,
    failed_total: u64,
    warnings: Vec<String>,
    /// Build caches: what happened to each store (`cleared` or `kept`, with why).
    stores: Vec<Value>,
}

const STORES_MAX: usize = 16;

const LIST_MAX: usize = 50;
const WARN_MAX: usize = 20;
/// Every per-host reply is at most this many bytes.
pub const REPLY_MAX: usize = 32 * 1024;

fn kept_list(map: &BTreeMap<String, u64>) -> Value {
    let mut v: Vec<(&String, &u64)> = map.iter().filter(|(_, n)| **n > 0).collect();
    v.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    Value::Array(v.into_iter().take(20).map(|(k, n)| json!({ "reason": k, "count": n })).collect())
}

/// A host result's status once what it removed is counted: a stop after removals is partial_error.
fn settled(status: &str, removed: u64, freed: u64) -> String {
    if (removed > 0 || freed > 0) && matches!(status, "error" | "skipped" | "lock_busy" | "unreachable") { "partial_error".into() } else { status.into() }
}

/// Severity order for combining multiple executed steps on one host: `unknown` (deletions unknown)
/// is strictly highest so an earlier clean `error` never masks a later `unknown`.
fn status_severity(status: &str) -> u8 {
    match status {
        "ok" => 0,
        "partial_error" => 1,
        "skipped" | "lock_busy" => 2,
        "unreachable" => 3,
        "error" => 4,
        _ => 5,
    }
}

/// Whether a step or host status represents a failure/error that must produce a non-zero exit code.
/// Intentional non-error outcomes (`ok`, `skipped`, `lock_busy`) return false.
fn step_is_error(status: &str) -> bool {
    matches!(status, "error" | "unknown" | "unreachable" | "partial_error")
}

/// Whether a composed host result had an error or partial error in its aggregate or any step.
fn result_has_error(res: &Value) -> bool {
    res["status"].as_str().is_some_and(step_is_error)
        || res["steps"]
            .as_array()
            .is_some_and(|steps| steps.iter().any(|s| s["status"].as_str().is_some_and(step_is_error)))
}

/// One host's result from its steps (RFC 3.2): `status` is the worst step status across executed
/// steps (upgraded to `partial_error` when non-unknown failures accompany actual removals); steps
/// not reached are `not_run`. Lists are the largest 50 with their totals, and the whole thing is
/// cut to fit `REPLY_MAX`.
fn compose(all: &[Step], done: &[(Step, StepOut)], with_steps: bool) -> Value {
    let mut status = "ok".to_string();
    let mut skip_reason = None;
    let mut agg = StepOut::default();
    let mut steps = Vec::new();
    for s in all.iter().chain(done.iter().map(|(s, _)| s).filter(|s| !all.contains(s))) {
        match done.iter().find(|(d, _)| d == s) {
            Some((_, o)) => {
                if status_severity(&o.status) > status_severity(&status) {
                    status = o.status.clone();
                    skip_reason = o.skip_reason.clone();
                }
                steps.push(json!({ "key": s.key, "scope": s.scope, "status": o.status, "removed_total": o.removed_containers + o.removed_paths,
                                   "freed_bytes": o.freed_bytes, "kept_total": o.kept_total, "failed_total": o.failed_total.max(o.failed.len() as u64) }));
                agg.removed.extend(o.removed.iter().cloned());
                agg.removed_containers += o.removed_containers;
                agg.removed_paths += o.removed_paths;
                agg.freed_bytes += o.freed_bytes;
                agg.kache_freed_bytes += o.kache_freed_bytes;
                agg.kept_total += o.kept_total;
                for (k, n) in &o.kept_by_reason {
                    *agg.kept_by_reason.entry(k.clone()).or_default() += n;
                }
                agg.failed_total += o.failed_total.max(o.failed.len() as u64);
                agg.failed.extend(o.failed.iter().cloned());
                agg.warnings.extend(o.warnings.iter().map(|w| cut(w, 200)));
                agg.stores.extend(o.stores.iter().cloned());
            }
            None => steps.push(json!({ "key": s.key, "scope": s.scope, "status": "not_run", "removed_total": 0, "freed_bytes": 0, "kept_total": 0, "failed_total": 0 })),
        }
    }
    // Removed something alongside a clean failure/skip/unreachable step: the host did part of its
    // work. Its result is partial_error; each step keeps its own status.
    if settled(&status, agg.removed_containers + agg.removed_paths, agg.freed_bytes) != status {
        let bad_idx = steps.iter().position(|x| x["status"] == status.as_str());
        let bad_key = bad_idx.and_then(|i| steps[i]["key"].as_str()).unwrap_or("a step");
        let ran_after = bad_idx.is_some_and(|i| steps[i + 1..].iter().any(|x| x["status"] != "not_run"));
        if ran_after {
            agg.warnings.insert(0, format!("Step {bad_key} failed ({status}); later independent steps still ran."));
        } else {
            agg.warnings.insert(0, format!("Stopped at {bad_key} ({status}) after removing what is listed here."));
        }
        status = "partial_error".into();
        skip_reason = None;
    }
    agg.removed.sort_by(|a, b| b.bytes.cmp(&a.bytes));
    let removed_total = agg.removed.len();
    let mut lim = LIST_MAX;
    loop {
        let mut v = json!({
            "status": status, "skip_reason": skip_reason,
            "removed_containers": agg.removed_containers, "removed_paths": agg.removed_paths,
            "freed_bytes": agg.freed_bytes, "kache_freed_bytes": agg.kache_freed_bytes,
            "kept_total": agg.kept_total, "kept_by_reason": kept_list(&agg.kept_by_reason),
            "removed": agg.removed.iter().take(lim).collect::<Vec<_>>(), "removed_total": removed_total,
            "failed": agg.failed.iter().take(lim).collect::<Vec<_>>(), "failed_total": agg.failed_total,
            "warnings": agg.warnings.iter().take(WARN_MAX.min(lim)).collect::<Vec<_>>(),
            "stores": agg.stores.iter().take(STORES_MAX).collect::<Vec<_>>(),
        });
        if with_steps {
            v["steps"] = Value::Array(steps.clone());
        }
        if serde_json::to_vec(&v).map_or(0, |b| b.len()) <= REPLY_MAX - 2048 || lim == 0 {
            return v;
        }
        lim /= 2;
    }
}

// ---------- the job: `peerswarm gc --apply --host <h>[,<h>...] --request <rid>` ----------

pub struct ApplyArgs {
    pub hosts: Vec<String>,
    pub kinds: Vec<String>,
    pub older_than_hours: u64,
    pub request_id: String,
    pub actor: gc::Actor,
    /// This job (`PEERSWARM_JOB_ID`): the run must be the job its metas record.
    pub job_id: i64,
    /// This job's unit (`PEERSWARM_JOB_UNIT`): the job row's unit, and its process an ancestor of this one.
    pub unit: Option<String>,
    /// `--allow-busy`: as its metas record it.
    pub allow_busy: bool,
}

pub struct Engine {
    /// The engine's checked path (`fleet_program`); `None` when a cleanup has only native steps.
    pub program: Option<String>,
    /// PeerSwarm's own executable, for the engine's leases (`PEERSWARM_BIN`).
    pub peerswarm: Option<String>,
    /// The probes this host's own `peerswarm gc` steps use (tests pass fakes).
    pub probes: gc::Probes,
    /// After a handed-over build-cache removal, check that the engine's exclusive ticket covered
    /// the whole domain (`engine_lease_covered`). Always on outside tests, whose fake engine takes
    /// no lease.
    pub check_hand_over: bool,
}

fn run_capped(argv: &[String], env: &[(&str, &str)], limit: Duration) -> Result<std::process::Output> {
    let mut cmd = std::process::Command::new(&argv[0]);
    cmd.args(&argv[1..]);
    // The engine's required lock set comes only from this run (a hand-over), never from the job's
    // own environment: the engine refuses --allow-busy alongside it.
    cmd.env_remove("CACHE_GC_REQUIRED_LOCKS");
    for (k, v) in env {
        cmd.env(k, v);
    }
    gc::output_within(cmd, limit)
}

/// Why a run wrote no usable report, from its error output (an engine config error writes no
/// report and says why on stderr): its last line, home paths hidden.
fn said(o: &std::process::Output) -> String {
    let err = String::from_utf8_lossy(&o.stderr);
    match err.lines().map(str::trim).rfind(|l| !l.is_empty()) {
        Some(l) => format!(" (it said: {})", cut(&home_rel_text(l), 120)),
        None => String::new(),
    }
}

/// What one engine run was asked for; its report must say the same, or it is not this run's.
struct Expect<'a> {
    mode: &'a str,
    class: &'a str,
    no_kache: bool,
    hours: u64,
    actor: &'a gc::Actor,
    plan_in: Option<&'a Path>,
    since: chrono::DateTime<chrono::Utc>,
    allow_busy: bool,
}

/// The one host entry of an engine report, only when the report is the one this run asked for:
/// this mode, class, kache choice, age, actor and session, this host alone (by its canonical name),
/// the plan it was given, and written after the run began. Anything else is not evidence.
fn bound_entry(path: &Path, host: &str, x: &Expect) -> std::result::Result<Value, String> {
    let v = read_json(path).ok_or_else(|| "it wrote no report".to_string())?;
    let check = |what: &str, ok: bool| if ok { Ok(()) } else { Err(format!("its report's {what} is not this run's")) };
    check("schema", v["schema"] == 1)?;
    check("mode", v["mode"] == x.mode)?;
    check("class", v["cleanup_class"] == x.class && (v["class"].is_null() || v["class"] == x.class))?;
    check("kache choice", v["no_kache"].as_bool() == Some(x.no_kache))?;
    check("age", v["older_than_hours"].as_f64() == Some(x.hours as f64))?;
    check("actor", v["actor"] == x.actor.name.as_str() && v["session"].as_str() == x.actor.session.as_deref())?;
    check("hosts", v["hosts_requested"] == json!([host]))?;
    // Run while busy: the report must say so. Otherwise it says false, or an engine from before
    // --allow-busy says nothing.
    check("busy choice", if x.allow_busy { v["allow_busy"] == true } else { v["allow_busy"].is_null() || v["allow_busy"] == false })?;
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    check("plan", match x.plan_in {
        None => v["plan_in"].is_null(),
        Some(p) => v["plan_in"].as_str().is_some_and(|s| canon(Path::new(s)) == canon(p)),
    })?;
    let at = v["generated_at_utc"].as_str().and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok()).map(|t| t.with_timezone(&chrono::Utc));
    let slack = chrono::Duration::seconds(5);
    check("time", at.is_some_and(|t| t + slack >= x.since && t <= chrono::Utc::now() + slack))?;
    let hosts = v["hosts"].as_array().ok_or_else(|| "its report lists no host".to_string())?;
    check("host", hosts.len() == 1 && hosts[0]["host"] == host)?;
    Ok(hosts[0].clone())
}

/// An engine exit that agrees with its report: ok, skipped and lock_busy exit 0; a run stopped by
/// a signal never agrees.
fn exit_agrees(o: &std::process::Output, status: &str) -> bool {
    o.status.code().is_some_and(|c| c == 0 || !matches!(status, "ok" | "skipped" | "lock_busy"))
}

/// Runs the engine for one report: the old file is removed first, so only this run's can be read.
fn engine_run(argv: &[String], env: &[(&str, &str)], limit: Duration, report: &Path) -> Result<std::process::Output> {
    if let Some(parent) = report.parent() {
        std::fs::create_dir_all(parent).context("the cleanup records folder could not be made")?;
    }
    match std::fs::remove_file(report) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(anyhow::Error::from(e).context("the last report could not be removed")),
    }
    run_capped(argv, env, limit)
}

// ---------- the scheduler reservation for one host ----------

/// A lease on one host for a whole cleanup or storage scan there. The guarantee:
///
/// From the host's first step to its last, every lock of its *cleanup domain*
/// (`exclusive_hosts::cleanup_domain`: each lock that covers the host, its own locks and each lock
/// it shares with other hosts, except locks marked `gc_reserve = false`) is held for this cleanup,
/// in one non-exclusive gate ticket granted at once or not at all. While it is held no exclusive
/// lease, and no lease at all on a lock with one slot, can start on any lock of the domain; leases
/// already held are seen by the in-use check, which runs again with this ticket left out right
/// after the grant and before every step. The domain must contain the host's own cleanup lock and
/// may hold a pressure-checked lock only alone (one ticket); otherwise the host is refused
/// (`lock_config`).
///
/// The engine's leases nest in the gate (its processes descend from this one; the engine leaves
/// out non-exclusive tickets of its own job). With one-slot locks only, holding the gate is
/// already exclusive, and the engine's exclusive build-cache lease nests in it for the whole
/// removal. When the domain has a lock with more than one slot, a lease nested in a shared gate
/// would not be exclusive, so a build-cache removal is handed over, and only to a lease known
/// before anything is removed to cover the whole domain: the engine (#584) removes build caches
/// only after it holds `--exclusive` on its build lock set (`engine_build_locks`, the engine's
/// `host_exclusive_build_lock` rule over the same config), and the job hands over only when that
/// set contains every lock of the domain. Otherwise the build-cache step is refused before the
/// gate is released, and nothing is removed (on the coordinator that means its GPUs need
/// `gc_reserve = false`). Handed over, the gate is released (a lease the job kept would be the
/// engine's ancestor and refuse its request); the engine takes its exclusive lease with no wait
/// and skips the host if anything took a lock in between, then removes. The job also passes the
/// domain to the engine (`CACHE_GC_REQUIRED_LOCKS`), and afterwards checks that the engine's
/// exclusive ticket under this job held it all (a contract check: a mismatch is an error). The
/// gate is taken again for any later step.
pub struct Reservation {
    pub seq: i64,
    pub locks: Vec<String>,
    /// A lock of the domain has more than one slot: a build-cache removal is handed over.
    pub hand_over: bool,
}

pub enum Reserve {
    Held(Reservation),
    Refused(HostUse),
}

/// A pressure-checked lock may wait this long for its probe, as the engine's does.
const PRESSURE_WAIT_SECS: u64 = 8;

/// The locks a cleanup of `host` reserves, checked against the rules above.
pub fn reservation_locks(ws: &Workspace, host: &str) -> std::result::Result<(Vec<String>, bool), HostUse> {
    let local = is_local(ws, host);
    let refuse = |reason: &str, why: String| HostUse { in_use: true, reason: Some(reason.into()), holder: Some(cut(&why, 120)), group: None };
    let domain = crate::exclusive_hosts::cleanup_domain(ws, host, local);
    let Some(own) = crate::exclusive_hosts::cleanup_shared_lock(ws, host, local) else {
        return Err(refuse("no_host_lock", format!("no configured lock covers {host}")));
    };
    if !domain.contains(&own) {
        return Err(refuse("lock_config", format!("{own}, {host}'s own cleanup lock, is marked gc_reserve = false")));
    }
    let defs = &ws.config.resources.definitions;
    let pressured: Vec<&String> = domain.iter().filter(|l| defs.get(*l).and_then(|d| d.pressure_check).unwrap_or(false)).collect();
    if !pressured.is_empty() && domain.len() > 1 {
        return Err(refuse("lock_config", format!("{} is pressure-checked and cannot be reserved with {}; mark the others gc_reserve = false",
            pressured.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", "), domain.iter().filter(|l| !pressured.contains(l)).cloned().collect::<Vec<_>>().join(", "))));
    }
    let wait = !pressured.is_empty();
    Ok((domain, wait))
}

pub fn reserve(ws: &Workspace, conn: &mut Connection, host: &str, max_run: u64, owner: &str, task: &str, in_use: InUse) -> Result<Reserve> {
    // In use already: its own reason and holder, and no ticket is asked for.
    let u = use_of(&in_use(&[])?, host);
    if u.in_use {
        return Ok(Reserve::Refused(u));
    }
    let (locks, pressured) = match reservation_locks(ws, host) {
        Ok(x) => x,
        Err(u) => return Ok(Reserve::Refused(u)),
    };
    let wait = if pressured { PRESSURE_WAIT_SECS } else { 0 };
    let label = cut(&format!("peerswarm {task} on {host}"), 120);
    let meta = crate::resource::TicketMeta { task: Some(task), branch: None, sha: None };
    let grant = match crate::resource::acquire_ticket_with_meta(ws, conn, &locks, false, true, wait, Some(max_run), false, 30, owner, &label, &meta)? {
        Ok(g) => g,
        Err(_) => return Ok(Reserve::Refused(HostUse { in_use: true, reason: Some("lease_busy".into()), holder: Some(cut(&format!("{} is taken or waited for", locks.join(", ")), 80)), group: None })),
    };
    // Granted: whether the host is in use is read again with this lease left out.
    match in_use(&[grant.ticket_seq]) {
        Ok(m) => {
            let u = use_of(&m, host);
            if u.in_use {
                let _ = crate::resource::release_ticket(conn, grant.ticket_seq);
                return Ok(Reserve::Refused(u));
            }
            let hand_over = locks.iter().any(|l| ws.resource_capacity(l) > 1);
            Ok(Reserve::Held(Reservation { seq: grant.ticket_seq, locks, hand_over }))
        }
        Err(err) => {
            let _ = crate::resource::release_ticket(conn, grant.ticket_seq);
            Err(err)
        }
    }
}

/// The locks the engine (#584) takes `--exclusive` before it removes build caches on `host`: its
/// `host_exclusive_build_lock` rule over the same config. `None` when that rule does not name one
/// set (the engine's choice would depend on file order): never handed over then.
pub fn engine_build_locks(ws: &Workspace, host: &str) -> Option<Vec<String>> {
    const BLOCKING: [&str; 9] = ["build", "maxq-build", "cpu-gate", "export-mem", "kakapo", "cassowary", "rhea", "moa", "sparks"];
    let defs = &ws.config.resources.definitions;
    let ssh = |d: &crate::config::ResourceDef| d.ssh_host.as_deref().map(str::trim).filter(|h| !h.is_empty()).map(str::to_string);
    if is_local(ws, host) {
        let local: Vec<&String> = defs.iter().filter(|(n, d)| ssh(d).is_none() && n.as_str() != "sparks").map(|(n, _)| n).collect();
        let build: Vec<String> = local.iter().filter(|n| BLOCKING.contains(&n.as_str()) || n.ends_with("-build")).map(|n| n.to_string()).collect();
        if !build.is_empty() {
            return Some(build);
        }
        return ["build", "cpu-gate"].iter().find(|n| defs.contains_key(**n)).map(|n| vec![n.to_string()]);
    }
    let mapped: Vec<&String> = defs.iter().filter(|(_, d)| ssh(d).as_deref() == Some(host)).map(|(n, _)| n).collect();
    let build: Vec<String> = mapped.iter().filter(|n| n.ends_with("-build")).map(|n| n.to_string()).collect();
    if !build.is_empty() {
        return Some(build);
    }
    if mapped.iter().any(|n| n.as_str() == host) {
        return Some(vec![host.to_string()]);
    }
    let spark = ws.config.remote_hosts.iter().any(|r| r.host.trim() == host && r.role.trim().starts_with("spark-rank-"));
    if spark && defs.contains_key("sparks") {
        return Some(vec!["sparks".into()]);
    }
    match mapped.as_slice() {
        [one] => Some(vec![one.to_string()]),
        _ => None,
    }
}

/// What the job does with its reservation before a build-cache removal.
pub enum HandOff {
    /// Held: the engine's lease nests in it.
    Keep,
    /// Held although a removal here would be handed over: the preview found nothing, so the
    /// engine removes nothing and takes no exclusive lease. Anything removed anyway is an error.
    Withheld,
    /// Released to the engine's exclusive lease, which covers these locks (the domain).
    Handed(Vec<String>),
    /// Not handed over and nothing is removed: why.
    Refused(String),
}

/// After a handed-over build-cache removal: one exclusive ticket under this job, granted since
/// `since`, held every lock of `locks` together.
pub fn engine_lease_covered(conn: &Connection, job_id: i64, since: &str, locks: &[String]) -> Result<bool> {
    let mut st = conn.prepare("SELECT resources_json FROM resource_tickets WHERE job_id = ?1 AND exclusive = 1 AND granted_at IS NOT NULL AND granted_at >= ?2")?;
    let rows = st.query_map(params![job_id, since], |r| r.get::<_, String>(0))?;
    for r in rows {
        let held: Vec<String> = serde_json::from_str(&r?).unwrap_or_default();
        if locks.iter().all(|l| held.contains(l)) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn release(conn: &mut Connection, r: Reservation) {
    let _ = crate::resource::release_ticket(conn, r.seq);
}

/// Per-host reservation state held across steps of `run_apply`.
enum HostGuard {
    /// Normal full-domain reservation ticket.
    Full(Reservation),
    /// G7 (`scraps` only): the shared coarse `"sparks"` lock is held solely by narrowed
    /// non-exclusive serving lock(s) excluding this host, so only `"sparks"` was skipped from the
    /// Rust reservation while any host-specific locks (e.g. `rhea`, `moa`) stay reserved in
    /// `inner`. `allow_busy` is NEVER enabled; both `in_use` and live DB `exclusive_hosts` are
    /// re-verified before every step and before `--apply`.
    NarrowedSparks { inner: Option<Reservation> },
}

impl HostGuard {
    fn ignore_tickets(&self) -> Vec<i64> {
        match self {
            HostGuard::Full(r) => vec![r.seq],
            HostGuard::NarrowedSparks { inner: Some(r) } => vec![r.seq],
            HostGuard::NarrowedSparks { inner: None } => Vec::new(),
        }
    }

    fn bypassed_narrowed_sparks(&self) -> bool {
        matches!(self, HostGuard::NarrowedSparks { .. })
    }

    fn release(self, conn: &mut Connection) {
        match self {
            HostGuard::Full(r) => release(conn, r),
            HostGuard::NarrowedSparks { inner: Some(r) } => release(conn, r),
            HostGuard::NarrowedSparks { inner: None } => {}
        }
    }
}

enum GuardReserve {
    Held(HostGuard),
    Refused(HostUse),
}

fn live_host_busy(ws: &Workspace, conn: &mut Connection, host: &str, ignore_tickets: &[i64]) -> Result<Option<HostUse>> {
    let opts = crate::exclusive_hosts::ExclusiveHostsOptions {
        ignore_tickets: ignore_tickets.to_vec(),
        ignore_jobs: Vec::new(),
    };
    let rep = crate::exclusive_hosts::exclusive_hosts(ws, conn, &opts)?;
    let map = in_use_map(ws, &rep);
    let u = use_of(&map, host);
    Ok(u.in_use.then_some(u))
}

#[allow(clippy::too_many_arguments)]
fn reserve_for_apply(
    ws: &Workspace,
    conn: &mut Connection,
    host: &str,
    max_run: u64,
    owner: &str,
    task: &str,
    allow_narrowed_sparks: bool,
    in_use: InUse,
) -> Result<GuardReserve> {
    // In use already: its own reason and holder, and no ticket is asked for.
    let u = use_of(&in_use(&[])?, host);
    if u.in_use {
        return Ok(GuardReserve::Refused(u));
    }
    let (locks, pressured) = match reservation_locks(ws, host) {
        Ok(x) => x,
        Err(u) => return Ok(GuardReserve::Refused(u)),
    };
    let wait = if pressured { PRESSURE_WAIT_SECS } else { 0 };
    let label = cut(&format!("peerswarm {task} on {host}"), 120);
    let meta = crate::resource::TicketMeta { task: Some(task), branch: None, sha: None };
    match crate::resource::acquire_ticket_with_meta(ws, conn, &locks, false, true, wait, Some(max_run), false, 30, owner, &label, &meta)? {
        Ok(g) => match in_use(&[g.ticket_seq]) {
            Ok(m) => {
                let u = use_of(&m, host);
                if u.in_use {
                    let _ = crate::resource::release_ticket(conn, g.ticket_seq);
                    return Ok(GuardReserve::Refused(u));
                }
                let hand_over = locks.iter().any(|l| ws.resource_capacity(l) > 1);
                Ok(GuardReserve::Held(HostGuard::Full(Reservation { seq: g.ticket_seq, locks, hand_over })))
            }
            Err(err) => {
                let _ = crate::resource::release_ticket(conn, g.ticket_seq);
                Err(err)
            }
        },
        Err(code) => {
            // G7: Only when `scraps` cannot reserve `"sparks"` solely because every active
            // (held or queued) `"sparks"` ticket is a narrowed non-exclusive serving lock
            // excluding `host`, skip ONLY `"sparks"` from the Rust reservation and still reserve
            // any remaining host-specific locks (e.g. `rhea`, `moa`).
            if allow_narrowed_sparks
                && code == crate::resource::EXIT_WAIT_TIMEOUT
                && locks.iter().any(|l| l == "sparks")
                && crate::exclusive_hosts::sparks_lock_narrowed_away_from_host(ws, conn, host, &[])?
            {
                let remaining: Vec<String> = locks.iter().filter(|l| l.as_str() != "sparks").cloned().collect();
                if remaining.is_empty() {
                    let u = use_of(&in_use(&[])?, host);
                    if u.in_use {
                        return Ok(GuardReserve::Refused(u));
                    }
                    return Ok(GuardReserve::Held(HostGuard::NarrowedSparks { inner: None }));
                }
                let rem_wait = if remaining
                    .iter()
                    .any(|l| ws.config.resources.definitions.get(l).and_then(|d| d.pressure_check).unwrap_or(false))
                {
                    PRESSURE_WAIT_SECS
                } else {
                    0
                };
                if let Ok(g) = crate::resource::acquire_ticket_with_meta(
                    ws,
                    conn,
                    &remaining,
                    false,
                    true,
                    rem_wait,
                    Some(max_run),
                    false,
                    30,
                    owner,
                    &label,
                    &meta,
                )? {
                    let recheck = (|| -> Result<Option<HostUse>> {
                        let u = use_of(&in_use(&[g.ticket_seq])?, host);
                        if u.in_use {
                            return Ok(Some(u));
                        }
                        live_host_busy(ws, conn, host, &[g.ticket_seq])
                    })();
                    match recheck {
                        Ok(Some(u)) => {
                            let _ = crate::resource::release_ticket(conn, g.ticket_seq);
                            return Ok(GuardReserve::Refused(u));
                        }
                        Ok(None) => {
                            let hand_over = remaining.iter().any(|l| ws.resource_capacity(l) > 1);
                            return Ok(GuardReserve::Held(HostGuard::NarrowedSparks {
                                inner: Some(Reservation { seq: g.ticket_seq, locks: remaining, hand_over }),
                            }));
                        }
                        Err(err) => {
                            let _ = crate::resource::release_ticket(conn, g.ticket_seq);
                            return Err(err);
                        }
                    }
                }
            }
            Ok(GuardReserve::Refused(HostUse {
                in_use: true,
                reason: Some("lease_busy".into()),
                holder: Some(cut(&format!("{} is taken or waited for", locks.join(", ")), 80)),
                group: None,
            }))
        }
    }
}

fn remember_classes(ws: &Workspace, host: &str, e: &Value) {
    if e["applicable_classes"].is_array() {
        let mut v = json!({ "applicable_classes": e["applicable_classes"], "present_build_caches": e["present_build_caches"], "at": now_iso() });
        if let Some(dp) = e["docker_present"].as_bool() {
            v["docker_present"] = dp.into();
        }
        let _ = write_json(&classes_path(ws, host), &v);
    }
}

fn engine_out(e: &Value, apply: bool) -> StepOut {
    let status = engine_status(e["status"].as_str().unwrap_or(""));
    let mut o = StepOut { status: status.into(), ..Default::default() };
    if let Some(r) = e["skip_reason"].as_str().filter(|r| !r.is_empty()) {
        o.skip_reason = Some(engine_reason(r));
    }
    let rows = |list: &Value| -> Vec<Row> {
        list.as_array().into_iter().flatten().map(|x| Row {
            path: engine_path(x),
            bytes: x["bytes"].as_u64().unwrap_or(0),
            kind: match x["cleanup_class"].as_str() {
                Some("build-caches") => "build_caches",
                Some("docker") => "docker",
                _ => "scraps",
            }.into(),
        }).collect()
    };
    let list = if apply { &e["removed"] } else { &e["candidates"] };
    o.removed = rows(list);
    let containers = list.as_array().map_or(0, |a| a.iter().filter(|x| x["kind"] == "wip_container").count() as u64);
    o.removed_containers = containers;
    o.removed_paths = o.removed.len() as u64 - containers;
    o.kache_freed_bytes = list.as_array().into_iter().flatten().filter(|x| x["kind"] == "kache").map(|x| x["bytes"].as_u64().unwrap_or(0)).sum();
    let sum: u64 = o.removed.iter().map(|r| r.bytes).sum();
    o.freed_bytes = if apply { e["totals"]["reclaimed_bytes_allocated"].as_u64().unwrap_or(sum) } else { e["totals"]["reclaimable_bytes"].as_u64().unwrap_or(sum) };
    for k in e["kept"].as_array().into_iter().flatten() {
        o.kept_total += 1;
        let key = k["reason_keys"].as_array().and_then(|a| a.first()).and_then(|x| x.as_str()).filter(|x| key_ok(x)).unwrap_or("other");
        *o.kept_by_reason.entry(key.to_string()).or_default() += 1;
    }
    let errors: Vec<String> = e["errors"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
    o.failed_total = errors.len() as u64;
    o.failed = errors.iter().map(|x| fail_row("", &home_rel_text(x))).collect();
    o.warnings = e["warnings"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(|w| cut(&home_rel_text(w), 200))).collect();
    if apply {
        // Per-store outcomes of a build-cache run: a store is cleared whole, kache loses old entries, or it is kept.
        let store = |x: &Value| x["rel"].as_str().filter(|r| !r.starts_with('/') && !r.is_empty()).map(|r| cut(r, 64));
        for x in e["removed"].as_array().into_iter().flatten().filter(|x| x["cleanup_class"] == "build-caches") {
            if let Some(name) = store(x) {
                o.stores.push(json!({ "store": name, "outcome": "cleared", "bytes": x["bytes"].as_u64().unwrap_or(0) }));
            }
        }
        for x in e["kept"].as_array().into_iter().flatten().filter(|x| x["cleanup_class"] == "build-caches") {
            if let Some(name) = store(x) {
                let why = x["reason_keys"].as_array().and_then(|a| a.first()).and_then(|k| k.as_str()).filter(|k| key_ok(k)).unwrap_or("other");
                o.stores.push(json!({ "store": name, "outcome": "kept", "reason": why }));
            }
        }
    }
    if !matches!(status, "ok" | "partial_error") {
        let text = |k: &str| e[k].as_str().filter(|t| !t.trim().is_empty());
        if let Some(d) = text("detail").or_else(|| text("error")) {
            o.warnings.push(cut(&home_rel_text(d), 200));
        }
    }
    o
}

/// An engine message with every `/home/<user>` shortened to `~`, wherever it stands (after a
/// space, `(`, `=`, `:` or a quote): it can name the remote cache root.
fn home_rel_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("/home/") {
        out.push_str(&rest[..i]);
        let after = &rest[i + "/home/".len()..];
        let user = after.find(|c: char| !(c.is_alphanumeric() || "._-".contains(c))).unwrap_or(after.len());
        if user > 0 {
            out.push('~');
        } else {
            out.push_str("/home/");
        }
        rest = &after[user..];
    }
    out.push_str(rest);
    out
}

/// Engine removals go into `events` as `gc.remove` rows, one transaction per step (A5), so the
/// host's Recent removals list has them. The engine's own JSONL audit on the host stays the record.
fn mirror(conn: &mut Connection, host: &str, actor: &gc::Actor, rows: &[Row]) -> Result<()> {
    let tx = conn.transaction()?;
    for r in rows {
        let d = json!({ "host": host, "path": r.path, "bytes": r.bytes, "kind": r.kind, "actor": actor.name, "session": actor.session,
                        "time": now_iso(), "result": "removed", "forced": false, "engine": true });
        tx.execute(
            "INSERT INTO events (kind, actor, summary, details_json, created_at) VALUES ('gc.remove', ?1, ?2, ?3, ?4)",
            params![actor.name, format!("Removed {} {} on {host}", r.kind, r.path), d.to_string(), now_iso()],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn engine_common(program: &str, host: &str, class: &str, no_kache: bool, hours: u64, actor: &gc::Actor, allow_busy: bool) -> Vec<String> {
    let mut v: Vec<String> = [program, "--hosts", host, "--class", class].iter().map(|s| s.to_string()).collect();
    if no_kache {
        v.push("--no-kache".into());
    }
    v.extend(["--older-than-hours".into(), hours.to_string(), "--actor".into(), actor.name.clone()]);
    if let Some(s) = &actor.session {
        v.extend(["--session".into(), s.clone()]);
    }
    if allow_busy {
        v.push("--allow-busy".into());
    }
    v.push("--json".into());
    v
}

/// One engine class on one host: the engine's preview, then removal of only what it listed
/// (`--plan-in`), each with its own time limit and each report bound to its run (`bound_entry`).
/// Before a build-cache removal the reservation is kept, handed over to a lease known to cover the
/// whole domain, or the removal is refused (`hand_off`, see `Reservation`).
#[allow(clippy::too_many_arguments)]
fn engine_step(
    ws: &Workspace,
    conn: &mut Connection,
    eng: &Engine,
    host: &str,
    step: Step,
    hours: u64,
    rid: &str,
    actor: &gc::Actor,
    job: i64,
    allow_busy: bool,
    hand_off: &mut dyn FnMut(&mut Connection, bool) -> HandOff,
    pre_apply_check: &mut dyn FnMut(&mut Connection) -> std::result::Result<(), StepOut>,
) -> StepOut {
    let Some(program) = eng.program.as_deref() else {
        return StepOut { status: "error".into(), warnings: vec!["Fleet cleanup is not configured on this server.".into()], ..Default::default() };
    };
    let class = match step.scope {
        "scraps" => "scraps",
        "docker" => "docker",
        _ => "build-caches",
    };
    let no_kache = is_local(ws, host) && step.scope == "build_caches";
    let env: Vec<(&str, &str)> = eng.peerswarm.as_deref().map(|p| vec![("PEERSWARM_BIN", p)]).unwrap_or_default();
    let plan_secs = engine_plan_secs(ws);
    let apply_secs = engine_apply_secs(ws);
    let plan_raw = raw_path(ws, host, rid, &format!("{}-plan", step.key));
    let mut plan = engine_common(program, host, class, no_kache, hours, actor, allow_busy);
    plan.extend(["--plan".into(), "--remote-timeout".into(), plan_secs.to_string(), "--plan-out".into(), plan_raw.display().to_string()]);
    let expect = |mode, plan_in, since| Expect { mode, class, no_kache, hours, actor, plan_in, since, allow_busy };
    let since = chrono::Utc::now();
    let ran = match engine_run(&plan, &env, plan_outer_limit(plan_secs), &plan_raw) {
        Ok(o) => o,
        Err(e) => {
            let msg = if let Some(t) = e.downcast_ref::<gc::SubprocessTimeout>() {
                format!("The engine's preview timed out after {} s and was stopped; nothing was removed by this step.", t.after.as_secs())
            } else {
                format!("The engine's preview did not finish: {e:#}")
            };
            return StepOut { status: "error".into(), warnings: vec![cut(&home_rel_text(&msg), 200)], ..Default::default() };
        }
    };
    let pe = match bound_entry(&plan_raw, host, &expect("plan", None, since)) {
        Ok(e) => e,
        Err(why) => return StepOut { status: "error".into(), warnings: vec![cut(&format!("The engine's preview cannot be used: {why}{}. Nothing was removed.", said(&ran)), 200)], ..Default::default() },
    };
    remember_classes(ws, host, &pe);
    let po = engine_out(&pe, false);
    if !exit_agrees(&ran, &po.status) {
        return StepOut { status: "error".into(), warnings: vec![format!("The engine's preview exited {:?} with a {} report. Nothing was removed.", ran.status.code(), po.status)], ..Default::default() };
    }
    if po.status != "ok" {
        // Nothing was removed: return the preview's own status (skipped, busy, unreachable, error).
        return StepOut { removed: Vec::new(), removed_containers: 0, removed_paths: 0, freed_bytes: 0, kache_freed_bytes: 0, stores: Vec::new(), ..po };
    }
    if let Err(stop_out) = pre_apply_check(conn) {
        return stop_out;
    }
    // `hand_off` is told whether the preview found anything: with nothing to remove the engine takes
    // no exclusive lease, so the reservation stays held.
    // Run while busy: no reservation, so nothing is handed over or checked against a lease.
    let (handed, withheld) = match if (class == "build-caches" || class == "docker") && !allow_busy { hand_off(conn, !po.removed.is_empty()) } else { HandOff::Keep } {
        HandOff::Keep => (None, false),
        HandOff::Withheld => (None, true),
        HandOff::Handed(locks) => (Some(locks), false),
        HandOff::Refused(why) => return StepOut { status: "error".into(), warnings: vec![cut(&why, 200)], ..Default::default() },
    };
    let required = handed.as_ref().map(|l| l.join(","));
    let mut env = env;
    if let Some(r) = &required {
        env.push(("CACHE_GC_REQUIRED_LOCKS", r.as_str()));
    }
    let handed_at = now_iso();
    let apply_raw = raw_path(ws, host, rid, step.key);
    let mut apply = engine_common(program, host, class, no_kache, hours, actor, allow_busy);
    apply.extend(["--apply".into(), "--plan-in".into(), plan_raw.display().to_string(), "--remote-timeout".into(), plan_secs.to_string(),
                  "--apply-timeout".into(), apply_secs.to_string(), "--plan-out".into(), apply_raw.display().to_string()]);
    let since = chrono::Utc::now();
    let ran = engine_run(&apply, &env, Duration::from_secs(apply_secs.saturating_add(ENGINE_APPLY_GRACE_SECS)), &apply_raw);
    // What it removed is known only from this run's own report, with an exit that agrees with it.
    let unknown = |why: String| StepOut { status: "unknown".into(), warnings: vec![cut(&home_rel_text(&why), 200)], ..Default::default() };
    let ran = match ran {
        Ok(o) => o,
        Err(e) => return unknown(format!("The engine did not finish: {e:#}")),
    };
    let ae = match bound_entry(&apply_raw, host, &expect("apply", Some(&plan_raw), since)) {
        Ok(e) => e,
        Err(why) => return unknown(format!("The engine's removal cannot be read: {why}{}.", said(&ran))),
    };
    if !exit_agrees(&ran, ae["status"].as_str().unwrap_or("")) {
        return unknown(format!("The engine exited {:?} with a {} report.", ran.status.code(), ae["status"].as_str().unwrap_or("?")));
    }
    remember_classes(ws, host, &ae);
    let mut out = engine_out(&ae, true);
    let removed_any = !out.removed.is_empty() || out.freed_bytes > 0;
    if withheld && removed_any {
        out.warnings.insert(0, cut("Build caches were removed although the preview found none, without the engine's exclusive lease.", 200));
        out.status = "error".into();
    }
    // A skipped or busy engine removed nothing and took no lease: nothing to check.
    let acted = matches!(out.status.as_str(), "ok" | "partial_error") || removed_any;
    if let (Some(locks), true, true) = (&handed, eng.check_hand_over, acted) {
        match engine_lease_covered(conn, job, &handed_at, locks) {
            Ok(true) => {}
            Ok(false) | Err(_) => {
                out.warnings.insert(0, cut(&format!("The engine's exclusive lease did not cover all of {} while it removed build caches.", locks.join(", ")), 200));
                if out.status == "ok" {
                    out.status = "error".into();
                }
            }
        }
    }
    if let Err(e) = mirror(conn, host, actor, &out.removed) {
        let mut out = out;
        out.warnings.push(cut(&format!("Removals could not be added to the audit list: {e:#}"), 200));
        return out;
    }
    out
}

/// One of this host's own `peerswarm gc` steps, stopped between removals at its deadline.
#[allow(clippy::too_many_arguments)]
fn native_step(ws: &Workspace, conn: &mut Connection, eng: &Engine, host: &str, step: Step, kinds: &[String], hours: u64, rid: &str, actor: &gc::Actor) -> StepOut {
    let mine: Vec<&str> = if step.key == "native_kache" {
        vec!["kache"]
    } else {
        gc::KINDS.iter().copied().filter(|k| NATIVE_SCRAPS.contains(k) && kinds.iter().any(|x| x == k)).collect()
    };
    let plan_file = native_plan_path(ws, host, rid, step.key);
    let deadline = Instant::now() + Duration::from_secs(NATIVE_STEP_SECS);
    let _ = std::fs::remove_file(&plan_file);
    let rep = gc::plan_then_apply_until(ws, conn, host, &mine, hours, actor, &eng.probes, &plan_file, Some(deadline));
    native_out(ws, rep)
}

fn native_out(ws: &Workspace, rep: Result<gc::ApplyReport>) -> StepOut {
    let rep = match rep {
        Ok(r) => r,
        Err(e) => {
            if let Some(b) = e.downcast_ref::<gc::GcLockBusy>() {
                return StepOut { status: "lock_busy".into(), skip_reason: Some(b.key.to_string()), ..Default::default() };
            }
            return StepOut { status: "error".into(), warnings: vec![cut(&home_rel_text(&format!("{e:#}")), 200)], ..Default::default() };
        }
    };
    let mut o = StepOut::default();
    o.removed = rep.removed.iter().map(|r| Row { path: rel_local(ws, &r.path), bytes: r.bytes, kind: r.kind.clone() }).collect();
    o.removed_paths = o.removed.len() as u64;
    o.freed_bytes = o.removed.iter().map(|r| r.bytes).sum();
    o.kache_freed_bytes = o.removed.iter().filter(|r| r.kind == "kache").map(|r| r.bytes).sum();
    for c in &rep.skipped {
        o.kept_total += 1;
        let key = c.live_reasons.first().map(|r| native_reason_key(r)).unwrap_or(if c.notes.is_empty() { "other" } else { "nothing_to_free" });
        *o.kept_by_reason.entry(key.to_string()).or_default() += 1;
    }
    o.failed = rep.failed.iter().map(|f| fail_row(&rel_local(ws, f["path"].as_str().unwrap_or("")), &home_rel_text(f["error"].as_str().unwrap_or("")))).collect();
    o.failed_total = o.failed.len() as u64;
    let timed_out = rep.failed.iter().any(|f| f["status"] == "unknown");
    if rep.deadline_reached {
        o.warnings.push(format!("Stopped at the {} s limit; the rest is left for the next cleanup.", NATIVE_STEP_SECS));
    }
    o.status = if timed_out { "unknown" } else if !rep.failed.is_empty() || rep.deadline_reached { "partial_error" } else { "ok" }.into();
    o
}

#[allow(clippy::too_many_arguments)]
fn progress(ws: &Workspace, host: &str, rid: &str, job: i64, started: &str, all: &[Step], done: &[(Step, StepOut)], running: Option<Step>) -> Result<()> {
    let steps: Vec<Value> = all.iter().map(|s| {
        let st = done.iter().find(|(d, _)| d == s).map(|(_, o)| o.status.clone()).unwrap_or_else(|| if Some(*s) == running { "running".into() } else { "not_run".into() });
        json!({ "key": s.key, "scope": s.scope, "status": st })
    }).collect();
    write_json(&progress_path(ws, host, rid), &json!({ "host": host, "request_id": rid, "job_id": job, "step_started": started, "steps": steps }))
}

fn write_summary(ws: &Workspace, host: &str, rid: &str, job: i64, started: Option<&str>, result: Value) -> Result<()> {
    write_json(&summary_path(ws, host, rid), &json!({ "host": host, "request_id": rid, "job_id": job, "started_at": started, "finished_at": now_iso(), "result": result }))
}

fn error_result(warning: &str) -> Value {
    let mut r = compose(&[], &[], true);
    r["status"] = "error".into();
    r["warnings"] = json!([cut(warning, 200)]);
    r
}

fn skipped_result(reason: &str, holder: Option<&str>) -> Value {
    let mut r = compose(&[], &[], true);
    r["status"] = "skipped".into();
    r["skip_reason"] = reason.into();
    r["skip_holder"] = json!(holder.map(|h| cut(h, 80)));
    r
}

/// How long a job may wait for its launcher to record the job's process (it is written right
/// after the job starts).
const JOB_PID_TRIES: u32 = if cfg!(test) { 3 } else { 50 };

/// This process must be the job: its row running (active), named by this process's unit, and the
/// row's process this one or an ancestor of it (or this process inside that systemd unit).
fn is_this_job(conn: &Connection, job: &JobRow, unit: Option<&str>) -> Result<()> {
    if !job.active() || job.status != "running" {
        bail!("job #{} is {}, not running; nothing was run", job.id, job.status);
    }
    let unit = unit.filter(|u| !u.is_empty()).with_context(|| format!("this process is not job #{}'s (no PEERSWARM_JOB_UNIT); nothing was run", job.id))?;
    let mine = std::fs::read_to_string("/proc/self/cgroup").ok().and_then(|t| crate::resource::parse_cgroup_systemd_unit(&t));
    let ancestors = crate::proc_util::ancestor_pids(std::process::id() as i64);
    for attempt in 0..JOB_PID_TRIES {
        let (row_unit, pid, ticks): (String, Option<i64>, Option<i64>) = conn
            .query_row("SELECT unit_name, pid, pid_start_ticks FROM jobs WHERE id = ?1", params![job.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .context("the jobs table could not be read")?;
        if row_unit != unit {
            bail!("this process's unit is not job #{}'s; nothing was run", job.id);
        }
        if mine.as_deref() == Some(row_unit.as_str()) {
            return Ok(());
        }
        if let Some(p) = pid {
            if ancestors.iter().any(|(ap, at)| *ap == p && ticks.is_none_or(|t| t == *at)) {
                return Ok(());
            }
            bail!("job #{}'s process is not this one or an ancestor of it; nothing was run", job.id);
        }
        if attempt + 1 < JOB_PID_TRIES {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    bail!("job #{} has no recorded process; nothing was run", job.id)
}

/// Before anything is contacted, reserved or written: this process must be the running job, and
/// that job the cleanup recorded for each of its hosts (its meta names this job, request, age,
/// actor, session and kinds), and no file of this request may belong to another run. A record
/// or the jobs table that cannot be read refuses the job too. Anything else refuses the whole job.
fn bind(ws: &Workspace, conn: &Connection, args: &ApplyArgs) -> Result<Vec<(String, Meta)>> {
    let rid = &args.request_id;
    let job = job_by_id(conn, args.job_id)?.with_context(|| format!("job #{} is not a known job; nothing was run", args.job_id))?;
    is_this_job(conn, &job, args.unit.as_deref())?;
    let mut out: Vec<(String, Meta)> = Vec::new();
    let mut union: Vec<String> = Vec::new();
    for h in &args.hosts {
        let host = resolve_host(ws, h).filter(|c| c == h).with_context(|| format!("--host {h}: not a configured host's own name; nothing was run"))?;
        if out.iter().any(|(x, _)| *x == host) {
            bail!("--host names {host} twice; nothing was run");
        }
        let m = read_meta(ws, &host, rid).with_context(|| format!("{host}: nothing was run"))?.with_context(|| format!("no cleanup {rid} is recorded for {host}; nothing was run"))?;
        let differs = if m.job_name != job.name || m.job_id.is_some_and(|id| id != args.job_id) {
            Some("job")
        } else if !matches!(m.state.as_str(), "launching" | "launched") {
            Some("launch state")
        } else if m.older_than_hours != args.older_than_hours {
            Some("age")
        } else if m.actor != args.actor.name || m.session != args.actor.session {
            Some("actor or session")
        } else if m.allow_busy != args.allow_busy {
            Some("busy choice (--allow-busy)")
        } else if m.kinds.is_empty() || m.kinds.iter().any(|k| !args.kinds.contains(k)) {
            Some("kinds")
        } else {
            None
        };
        if let Some(what) = differs {
            bail!("{host}: this job's {what} is not the cleanup recorded for request {rid}; nothing was run");
        }
        for f in [progress_path(ws, &host, rid), summary_path(ws, &host, rid)] {
            let v = read_record(&f).with_context(|| format!("{host}: nothing was run"))?;
            if v.is_some_and(|v| v["job_id"].as_i64() != Some(args.job_id) || v["host"] != host.as_str()) {
                bail!("{host}: {} belongs to another run; nothing was run", f.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default());
            }
        }
        for k in &m.kinds {
            if !union.contains(k) {
                union.push(k.clone());
            }
        }
        out.push((host, m));
    }
    let (mut a, mut b) = (union, args.kinds.clone());
    a.sort();
    b.sort();
    if a != b {
        bail!("--kinds {} is not the kinds recorded for request {rid}; nothing was run", args.kinds.join(","));
    }
    Ok(out)
}

/// Before each step of a host: this run's lease on it (taken again after a hand-over), then the
/// host's in-use state read with that lease left out. `Err` is the step that stops the host.
#[allow(clippy::too_many_arguments)]
fn turn(ws: &Workspace, conn: &mut Connection, host: &str, step: Step, budget: u64, args: &ApplyArgs, held: &mut Option<HostGuard>, in_use: InUse) -> std::result::Result<(), (StepOut, Option<String>)> {
    let stop = |u: HostUse| {
        let reason = u.reason.unwrap_or_else(|| "in_use_unknown".into());
        (StepOut { status: "skipped".into(), skip_reason: Some(reason), ..Default::default() }, u.holder)
    };
    let failed = |e: anyhow::Error| (StepOut { status: "error".into(), warnings: vec![cut(&home_rel_text(&format!("Whether {host} is in use could not be read, so it was left alone: {e:#}")), 200)], ..Default::default() }, None);
    let allow_narrowed_sparks = step.scope == "scraps";
    if !allow_narrowed_sparks && held.as_ref().is_some_and(HostGuard::bypassed_narrowed_sparks) {
        if let Some(g) = held.take() {
            g.release(conn);
        }
    }
    if held.is_none() {
        match reserve_for_apply(ws, conn, host, budget, &args.actor.name, &format!("host-gc-{}", args.request_id), allow_narrowed_sparks, in_use) {
            Ok(GuardReserve::Held(g)) => *held = Some(g),
            Ok(GuardReserve::Refused(u)) => return Err(stop(u)),
            Err(e) => return Err(failed(e)),
        }
        return Ok(());
    }
    let ignore = held.as_ref().map(HostGuard::ignore_tickets).unwrap_or_default();
    match in_use(&ignore) {
        Ok(m) => {
            let u = use_of(&m, host);
            if u.in_use {
                return Err(stop(u));
            }
        }
        Err(e) => return Err(failed(e)),
    }
    if held.as_ref().is_some_and(HostGuard::bypassed_narrowed_sparks) {
        match live_host_busy(ws, conn, host, &ignore) {
            Ok(Some(u)) => return Err(stop(u)),
            Ok(None) => {}
            Err(e) => return Err(failed(e)),
        }
    }
    Ok(())
}

/// The job. Hosts in order. Each host runs its steps under its own reservation, checked for use
/// before every step; within a host `ok`, `partial_error`, and clean `error` steps allow later
/// independent phases to proceed while `unreachable`, `skipped`, `lock_busy`, and `unknown` stop
/// the host. Every host gets its summary written before the job exits; returns `Ok(1)` whenever
/// any host summary or executed step recorded an error, partial error, unreachable, or unknown
/// outcome (never silently returning `Ok(0)` on failure). A host this job already finished, or
/// started before it was restarted, is never run again.
pub fn run_apply(ws: &Workspace, conn: &mut Connection, args: &ApplyArgs, eng: &Engine, in_use: InUse) -> Result<i32> {
    let rid = args.request_id.as_str();
    let job = args.job_id;
    let mut any_error = false;
    for (host, m) in bind(ws, conn, args)? {
        // Read strictly: a summary or progress file that cannot be read is never "not started".
        if let Some(existing) = read_record(&summary_path(ws, &host, rid))? {
            if summary_result(&existing).is_some_and(|r| result_has_error(&r)) {
                any_error = true;
            }
            continue;
        }
        if read_record(&progress_path(ws, &host, rid))?.is_some() {
            let mut r = compose(&[], &[], true);
            r["status"] = "unknown".into();
            r["warnings"] = json!(["An earlier start of this cleanup stopped part-way on this host. It was not run again; some things may have been removed."]);
            any_error = true;
            write_summary(ws, &host, rid, job, None, r)?;
            continue;
        }
        let kinds = m.kinds.clone();
        let known = host_kinds(ws, &host).keys;
        if kinds.iter().any(|k| !known.contains(k)) {
            any_error = true;
            write_summary(ws, &host, rid, job, None, error_result(&format!("{host} does not list these kinds: {}", kinds.join(", "))))?;
            continue;
        }
        let all = steps(is_local(ws, &host), &kinds);
        let budget = host_max_run_for(ws, &all);
        let started = now_iso();
        let mut held: Option<HostGuard> = None;
        let mut done: Vec<(Step, StepOut)> = Vec::new();
        for (i, s) in all.iter().enumerate() {
            // Run while busy: no reservation and no in-use check; the engine's own guards decide.
            if let Err((out, holder)) = if args.allow_busy { Ok(()) } else { turn(ws, conn, &host, *s, budget, args, &mut held, in_use) } {
                if i == 0 {
                    // Nothing was contacted: the host's result is the reason it was left alone.
                    let r = if out.status == "skipped" {
                        skipped_result(out.skip_reason.as_deref().unwrap_or("in_use_unknown"), holder.as_deref())
                    } else {
                        any_error = true;
                        error_result(out.warnings.first().map(String::as_str).unwrap_or(""))
                    };
                    write_summary(ws, &host, rid, job, None, r)?;
                } else {
                    let mut out = out;
                    if let Some(h) = holder {
                        out.warnings.push(cut(&format!("{host} became busy ({h})."), 200));
                    }
                    done.push((*s, out));
                }
                break;
            }
            if let Err(e) = progress(ws, &host, rid, job, &started, &all, &done, Some(*s)) {
                if let Some(g) = held.take() {
                    g.release(conn);
                }
                return Err(e);
            }
            let out = match s.key {
                "native_scraps" | "native_kache" => native_step(ws, conn, eng, &host, *s, &kinds, args.older_than_hours, rid, &args.actor),
                _ => {
                    let bypassed_sparks = held.as_ref().is_some_and(HostGuard::bypassed_narrowed_sparks);
                    let ignore_for_recheck = held.as_ref().map(HostGuard::ignore_tickets).unwrap_or_default();
                    engine_step(
                        ws,
                        conn,
                        eng,
                        &host,
                        *s,
                        args.older_than_hours,
                        rid,
                        &args.actor,
                        job,
                        args.allow_busy,
                        &mut |c: &mut Connection, candidates: bool| {
                            // One-slot locks stay held, and the engine's exclusive lease nests in them. With a
                            // lock that has spare slots, handed over only to an engine lease that covers the
                            // whole domain; otherwise refused while still held, before anything is removed.
                            // With nothing to remove it stays held: the engine takes no lease then.
                            let Some(r) = held.as_ref().and_then(|g| match g {
                                HostGuard::Full(r) if r.hand_over => Some(r),
                                _ => None,
                            }) else {
                                return HandOff::Keep;
                            };
                            if !candidates {
                                return HandOff::Withheld;
                            }
                            let engine = engine_build_locks(ws, &host);
                            let missing: Vec<String> = r.locks.iter().filter(|l| !engine.as_ref().is_some_and(|e| e.contains(l))).cloned().collect();
                            if !missing.is_empty() {
                                return HandOff::Refused(format!(
                                    "Build caches on {host} were not removed: the engine's exclusive lease ({}) would not cover {}. Nothing was removed.",
                                    engine.map(|e| e.join(", ")).unwrap_or_else(|| "not known".into()),
                                    missing.join(", ")
                                ));
                            }
                            let Some(HostGuard::Full(r)) = held.take() else { return HandOff::Keep };
                            let locks = r.locks.clone();
                            release(c, r);
                            HandOff::Handed(locks)
                        },
                        &mut |c: &mut Connection| {
                            if args.allow_busy || !bypassed_sparks {
                                return Ok(());
                            }
                            let stop_u = |u: HostUse| {
                                let mut out = StepOut {
                                    status: "skipped".into(),
                                    skip_reason: Some(u.reason.unwrap_or_else(|| "in_use_unknown".into())),
                                    ..Default::default()
                                };
                                if let Some(h) = u.holder {
                                    out.warnings.push(cut(&format!("{host} became busy ({h})."), 200));
                                }
                                out
                            };
                            let fail_e = |e: anyhow::Error| StepOut {
                                status: "error".into(),
                                warnings: vec![cut(&home_rel_text(&format!("Whether {host} is in use could not be read, so it was left alone: {e:#}")), 200)],
                                ..Default::default()
                            };
                            match in_use(&ignore_for_recheck) {
                                Ok(m) => {
                                    let u = use_of(&m, &host);
                                    if u.in_use {
                                        return Err(stop_u(u));
                                    }
                                }
                                Err(e) => return Err(fail_e(e)),
                            }
                            match live_host_busy(ws, c, &host, &ignore_for_recheck) {
                                Ok(Some(u)) => Err(stop_u(u)),
                                Ok(None) => Ok(()),
                                Err(e) => Err(fail_e(e)),
                            }
                        },
                    )
                }
            };
            // Continue across independent phases on clean `error` (e.g., engine preview timeout)
            // while still stopping immediately on hard host/lock/unknown conditions.
            let go_on = matches!(out.status.as_str(), "ok" | "partial_error" | "error");
            done.push((*s, out));
            if !go_on {
                break;
            }
        }
        if let Some(g) = held.take() {
            g.release(conn);
        }
        if done.is_empty() {
            continue;
        }
        progress(ws, &host, rid, job, &started, &all, &done, None)?;
        let result = compose(&all, &done, true);
        if result_has_error(&result) {
            any_error = true;
        }
        write_summary(ws, &host, rid, job, Some(&started), result)?;
    }
    Ok(if any_error { 1 } else { 0 })
}

/// The preview job for engine kinds or another host: a bounded summary in `out`, nothing removed.
/// The last preview is removed first, so a preview that fails completely leaves none; when some
/// independent steps succeed and another errors/times out, the partial preview is written to `out`
/// with warnings and `Ok(1)` is returned so the job never silently claims exit 0.
///
/// The dashboard's preview job (`job`) holds the host's reservation for the preview. A preview
/// typed at a terminal (no job) holds none: it removes nothing, and a ticket with no job would be
/// taken by the engine for another run's lease (on a Spark, a serving lock) and skip the host.
/// It still checks that the host is not in use, and the engine still takes its own shared lease.
#[allow(clippy::too_many_arguments)]
pub fn run_preview(ws: &Workspace, conn: &mut Connection, host: &str, kinds: &[String], hours: u64, eng: &Engine, actor: &gc::Actor, out: &Path, job: Option<i64>, allow_busy: bool, in_use: InUse) -> Result<i32> {
    let host = resolve_host(ws, host).filter(|c| c == host).with_context(|| format!("gc --host {host}: not a configured host's own name"))?;
    match std::fs::remove_file(out) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(anyhow::Error::from(e).context("the last preview could not be removed")),
    }
    // Run while busy: no in-use check and no reservation (a preview removes nothing).
    if !allow_busy {
        let u = use_of(&in_use(&[])?, &host);
        if u.in_use {
            bail!("{host} is in use ({}); nothing was contacted", u.reason.as_deref().unwrap_or("in use"));
        }
    }
    let all = steps(is_local(ws, &host), kinds);
    let preview_budget = preview_max_run_for(ws, &all);
    let r = match job {
        _ if allow_busy => None,
        None => None,
        Some(_) => match reserve(ws, conn, &host, preview_budget, &actor.name, &format!("host-gc-plan-{}", slug(&host)), in_use)? {
            Reserve::Held(r) => Some(r),
            Reserve::Refused(u) => bail!("{host} is in use ({}); nothing was contacted", u.reason.as_deref().unwrap_or("in use")),
        },
    };
    let res = preview_parts(ws, conn, &host, &all, kinds, hours, eng, actor, allow_busy);
    if let Some(r) = r {
        release(conn, r);
    }
    let (parts, candidates, containers, paths) = res?;
    let any_error = parts.iter().any(|(_, o)| step_is_error(&o.status));
    write_preview(&host, kinds, hours, parts, candidates, containers, paths, out)?;
    Ok(if any_error { 1 } else { 0 })
}

type Parts = (Vec<(Step, StepOut)>, Vec<Value>, u64, u64);

#[allow(clippy::too_many_arguments)]
fn preview_parts(ws: &Workspace, conn: &Connection, host: &str, all: &[Step], kinds: &[String], hours: u64, eng: &Engine, actor: &gc::Actor, allow_busy: bool) -> Result<Parts> {
    let mut parts: Vec<(Step, StepOut)> = Vec::new();
    let mut candidates: Vec<Value> = Vec::new();
    let mut containers = 0u64;
    let mut paths = 0u64;
    let plan_secs = engine_plan_secs(ws);
    for s in all.iter().copied() {
        let o = if s.key.starts_with("engine_") {
            let err_step = |msg: String| StepOut { status: "error".into(), warnings: vec![cut(&home_rel_text(&msg), 200)], ..Default::default() };
            let Some(program) = eng.program.as_deref() else {
                parts.push((s, err_step("Fleet cleanup is not configured on this server.".into())));
                continue;
            };
            let class = match s.scope {
                "scraps" => "scraps",
                "docker" => "docker",
                _ => "build-caches",
            };
            let no_kache = is_local(ws, host) && s.scope == "build_caches";
            let raw = dir(ws).join(format!("{}-plan.raw-{}.json", slug(host), s.key));
            let mut argv = engine_common(program, host, class, no_kache, hours, actor, allow_busy);
            argv.extend(["--plan".into(), "--remote-timeout".into(), plan_secs.to_string(), "--plan-out".into(), raw.display().to_string()]);
            let env: Vec<(&str, &str)> = eng.peerswarm.as_deref().map(|p| vec![("PEERSWARM_BIN", p)]).unwrap_or_default();
            let since = chrono::Utc::now();
            match engine_run(&argv, &env, plan_outer_limit(plan_secs), &raw) {
                Err(e) => {
                    let msg = if let Some(t) = e.downcast_ref::<gc::SubprocessTimeout>() {
                        format!("The engine's preview of {} timed out after {} s and was stopped.", s.key, t.after.as_secs())
                    } else {
                        format!("The engine's preview of {} did not finish: {e:#}", s.key)
                    };
                    err_step(msg)
                }
                Ok(ran) => match bound_entry(&raw, host, &Expect { mode: "plan", class, no_kache, hours, actor, plan_in: None, since, allow_busy }) {
                    Err(why) => err_step(format!("the engine's preview of {} cannot be used: {why} (exit {:?}){}", s.key, ran.status.code(), said(&ran))),
                    Ok(e) => {
                        let o = engine_out(&e, false);
                        if !exit_agrees(&ran, &o.status) {
                            err_step(format!("the engine's preview of {} exited {:?} with a {} report", s.key, ran.status.code(), o.status))
                        } else {
                            remember_classes(ws, host, &e);
                            if o.status == "ok" {
                                for x in e["candidates"].as_array().into_iter().flatten() {
                                    let row_kind = match x["cleanup_class"].as_str() {
                                        Some("build-caches") => "build_caches",
                                        Some("docker") => "docker",
                                        _ => "scraps",
                                    };
                                    candidates.push(json!({ "path": engine_path(x), "bytes": x["bytes"].as_u64().unwrap_or(0),
                                        "kind": row_kind,
                                        "age_secs": (x["age_hours"].as_f64().unwrap_or(0.0) * 3600.0) as u64 }));
                                }
                                containers += e["totals"]["reclaimable_containers"].as_u64().unwrap_or(0);
                                paths += e["totals"]["reclaimable_paths"].as_u64().unwrap_or(0)
                                    + e["totals"]["reclaimable_docker_images"].as_u64().unwrap_or(0);
                            }
                            o
                        }
                    }
                },
            }
        } else {
            let mine: Vec<&str> = if s.key == "native_kache" { vec!["kache"] } else { gc::KINDS.iter().copied().filter(|k| NATIVE_SCRAPS.contains(k) && kinds.iter().any(|x| x == k)).collect() };
            match gc::plan(ws, conn, host, &mine, hours, &eng.probes) {
                Ok(p) => {
                    let mut o = StepOut { status: "ok".into(), ..Default::default() };
                    for (k, cs) in &p.categories {
                        for c in cs {
                            if c.live {
                                o.kept_total += 1;
                                *o.kept_by_reason.entry(native_reason_key(c.live_reasons.first().map(String::as_str).unwrap_or("")).to_string()).or_default() += 1;
                            } else {
                                candidates.push(json!({ "path": rel_local(ws, &c.path), "bytes": c.bytes, "kind": k, "age_secs": c.age }));
                                paths += 1;
                                o.freed_bytes += c.bytes;
                                if k == "kache" {
                                    o.kache_freed_bytes += c.bytes;
                                }
                            }
                        }
                    }
                    o
                }
                Err(e) => StepOut {
                    status: "error".into(),
                    warnings: vec![cut(&home_rel_text(&format!("The preview of {} failed: {e:#}", s.key)), 200)],
                    ..Default::default()
                },
            }
        };
        let go_on = matches!(o.status.as_str(), "ok" | "partial_error" | "error");
        parts.push((s, o));
        if !go_on {
            break;
        }
    }
    if parts.iter().all(|(_, o)| o.status != "ok") {
        let why: Vec<String> = parts.iter().map(|(s, o)| format!("{}: {}{}", s.key, o.status, o.warnings.first().map(|w| format!(" ({w})")).unwrap_or_default())).collect();
        bail!("the preview found nothing it could read on {host}: {}", why.join("; "));
    }
    Ok((parts, candidates, containers, paths))
}

#[allow(clippy::too_many_arguments)]
fn write_preview(host: &str, kinds: &[String], hours: u64, parts: Vec<(Step, StepOut)>, mut candidates: Vec<Value>, containers: u64, paths: u64, out: &Path) -> Result<()> {
    candidates.sort_by(|a, b| b["bytes"].as_u64().cmp(&a["bytes"].as_u64()));
    let total = candidates.len();
    let mut kept = BTreeMap::new();
    let mut warnings = Vec::new();
    for (s, o) in &parts {
        for (k, n) in &o.kept_by_reason {
            *kept.entry(k.clone()).or_insert(0u64) += n;
        }
        if o.status != "ok" {
            warnings.push(cut(&format!("{}: {}", s.key, o.status), 200));
        }
        warnings.extend(o.warnings.iter().cloned());
    }
    let mut lim = LIST_MAX;
    loop {
        let v = json!({ "host": host, "kinds": kinds, "older_than_hours": hours, "generated_at": now_iso(),
            "reclaimable_containers": containers, "reclaimable_paths": paths,
            "reclaimable_bytes": parts.iter().filter(|(_, o)| o.status == "ok").map(|(_, o)| o.freed_bytes).sum::<u64>(),
            "kache_reclaimable_bytes": parts.iter().map(|(_, o)| o.kache_freed_bytes).sum::<u64>(),
            "kept_total": parts.iter().map(|(_, o)| o.kept_total).sum::<u64>(), "kept_by_reason": kept_list(&kept),
            "candidates": candidates.iter().take(lim).collect::<Vec<_>>(), "candidates_total": total,
            "warnings": warnings.iter().take(WARN_MAX).collect::<Vec<_>>() });
        if serde_json::to_vec(&v).map_or(0, |b| b.len()) <= REPLY_MAX - 2048 || lim == 0 {
            return write_json(out, &v);
        }
        lim /= 2;
    }
}

// ---------- requests: one host ----------

const DEFAULT_AGE_HOURS: u64 = 12;

/// Checked kinds (in the host's own order) and age of a per-host request.
fn host_request(kinds_of: &HostKinds, body: &Value, need_kinds: bool) -> std::result::Result<(Vec<String>, u64), Reply> {
    let raw: Vec<String> = match &body["kinds"] {
        Value::Null => Vec::new(),
        Value::Array(a) if a.iter().all(|k| k.is_string()) => a.iter().filter_map(|k| k.as_str().map(String::from)).collect(),
        _ => return Err(err(400, "bad_request", "kinds must be a list of names")),
    };
    if let Some(bad) = raw.iter().find(|k| !kinds_of.keys.contains(k)) {
        return Err(err(400, "bad_request", &format!("this host does not list the kind '{}'", cut(bad, 40))));
    }
    let kinds: Vec<String> = if raw.is_empty() && !need_kinds { kinds_of.keys.clone() } else { kinds_of.keys.iter().filter(|k| raw.contains(k)).cloned().collect() };
    if kinds.is_empty() {
        return Err(err(400, "bad_request", "choose at least one kind to remove"));
    }
    if !body["older_than_days"].is_null() {
        return Err(err(400, "stale_page", "This page is out of date. Reload it, then choose the age again."));
    }
    let hours = match &body["older_than_hours"] {
        Value::Null => DEFAULT_AGE_HOURS,
        h => h.as_u64().filter(|h| (gc::MIN_AGE_HOURS..=gc::MAX_AGE_HOURS).contains(h)).ok_or_else(|| {
            err(400, "bad_request", &format!("older_than_hours must be {} to {}", gc::MIN_AGE_HOURS, gc::MAX_AGE_HOURS))
        })?,
    };
    Ok((kinds, hours))
}

fn request_id(body: &Value) -> std::result::Result<String, Reply> {
    let rid = body["request_id"].as_str().unwrap_or("");
    if !(8..=40).contains(&rid.len()) || !rid.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(err(400, "bad_request", "request_id must be 8 to 40 letters and digits"));
    }
    Ok(rid.to_string())
}

fn confirmed(body: &Value) -> bool {
    body["confirm"] == "build_caches"
}

fn confirm_required() -> Reply {
    err(400, "confirm_required", "This page is out of date. Reload it, then try again.")
}

fn in_use_unreadable(e: &anyhow::Error) -> Reply {
    err(503, "in_use_unknown", &cut(&format!("Which hosts are in use could not be read, so nothing was started: {e:#}"), 200))
}

fn peerswarm_cmd(ws: &Workspace, sub: &[String]) -> Result<Vec<String>> {
    Ok([crate::jobs::resolve_peerswarm_exe()?, "--root".into(), ws.repo_root.display().to_string()].into_iter().chain(sub.iter().cloned()).collect())
}

/// The job's command for one cleanup of `hosts` (one host, or a group in order).
///
/// Driver-job contract (what the fleet engine may rely on to tell these jobs apart, #585 I4):
/// every cleanup, preview and storage-scan job runs on the coordinator (`jobs.host = 'local'`,
/// `jobs.exec_mode = 'local'`) and names its target hosts with `--host` in `jobs.command` (one
/// argument, comma-separated):
///   - `host-gc-apply-<host>-<rid>` or `host-gc-apply-group-<group>-<rid>`:
///     `<peerswarm> --root <repo> gc --apply --host <h1>[,<h2>...] --kinds <k,...> --older-than-hours <n> --request <rid> --actor operator-ui [--session ui-<16 hex>]`
///   - `host-gc-plan-<host>`: `<peerswarm> --root <repo> gc --plan --host <h> --kinds <k,...> --older-than-hours <n> --actor operator-ui --out <file>`
///   - `host-storage-<host>`: `<peerswarm> --root <repo> disk --scan-out <file> --host <h>` (no `--host`: this host's own scan)
///
/// A driver's targets are its `--host` list; one whose targets do not include the coordinator is
/// not work on the coordinator. Its lease on a target is a held ticket with `is_gate = 1`,
/// `exclusive = 0`, `resources_json` = that host's cleanup domain (`reservation_locks`: every lock
/// covering it but `gc_reserve = false` ones), `task` `host-gc-<rid>`,
/// `host-gc-plan-<host>` or `host-storage-<host>`, and `job_id` the driver's job.
fn apply_cmd(ws: &Workspace, hosts: &[String], kinds: &[String], hours: u64, rid: &str, session: Option<&str>, allow_busy: bool) -> Result<Vec<String>> {
    let mut sub: Vec<String> = ["gc", "--apply", "--host", &hosts.join(","), "--kinds", &kinds.join(","), "--older-than-hours", &hours.to_string(),
                                "--request", rid, "--actor", UI_ACTOR].iter().map(|s| s.to_string()).collect();
    if let Some(s) = session {
        sub.extend(["--session".into(), s.into()]);
    }
    if allow_busy {
        sub.push("--allow-busy".into());
    }
    peerswarm_cmd(ws, &sub)
}

#[allow(clippy::too_many_arguments)]
fn meta_for(host: &str, rid: &str, job_name: &str, kinds: &[String], hours: u64, batch: Option<&str>, group: Option<&str>, session: Option<&str>, max_run: u64, allow_busy: bool) -> Meta {
    let scopes = SCOPES.iter().filter(|s| kinds.iter().any(|k| scope_of(k) == **s)).map(|s| s.to_string()).collect();
    Meta { host: host.into(), request_id: rid.into(), state: "launching".into(), job_id: None, job_name: job_name.into(), kinds: kinds.to_vec(), scopes,
           older_than_hours: hours, batch_id: batch.map(String::from), group: group.map(String::from), created_at: now_iso(), error: None,
           actor: UI_ACTOR.into(), session: session.map(String::from), max_run_secs: max_run, reconciled_at: None, allow_busy }
}

/// A cleanup this host must wait for (409 busy), checked before whether the host is in use.
/// What a host's records say before a cleanup is launched there, read once: this request's meta
/// (with its job id), a job already queued under this request's name, and the newest cleanup's
/// view. `Err` when any of it cannot be read; the launch decision uses only this.
struct Prior {
    same: Option<(Meta, Option<i64>)>,
    named: Option<JobRow>,
    newest: Option<View>,
}

fn prior(ws: &Workspace, conn: &Connection, host: &str, rid: &str, name: &str) -> Result<Prior> {
    let same = match read_meta(ws, host, rid)? {
        Some(m) => {
            let id = match m.job_id {
                Some(id) => Some(id),
                None => job_named(conn, &m.job_name)?.map(|j| j.id),
            };
            Some((m, id))
        }
        None => None,
    };
    let named = job_named(conn, name)?;
    let newest = newest_run(ws, conn, host)?.map(|r| view(ws, &r, host));
    Ok(Prior { same, named, newest })
}

/// 409 when the newest cleanup of a host blocks another.
fn busy_reply(newest: Option<&View>, host: &str) -> Option<Reply> {
    let v = newest.filter(|v| v.blocking)?;
    let msg = if v.state == "unknown" {
        format!("The last cleanup on {host} may still be running (its job cannot be found). Try again later.")
    } else {
        format!("A cleanup is already running on {host}.")
    };
    Some((409, json!({ "error": msg, "code": "busy", "job_id": v.job_id })))
}

/// A remote host's kinds all come from the engine: with no engine there is nothing to run there.
fn fleet_needed(ws: &Workspace, host: &str, kinds_in_body: bool, body: &Value) -> Option<Reply> {
    let engine_kind = body["kinds"].as_array().is_some_and(|a| a.iter().any(|k| k == "scraps" || k == "docker" || k == "build_caches"));
    if !is_local(ws, host) || (kinds_in_body && engine_kind) {
        return fleet_program(ws).err();
    }
    None
}

/// Writes every meta (`launching`), queues the job, then writes each meta again with its job id.
fn launch_metas(ws: &Workspace, metas: &mut [Meta], name: &str, cmd: Result<Vec<String>>, max_run: u64, launch: Launch) -> std::result::Result<i64, String> {
    for m in metas.iter() {
        write_json(&meta_path(ws, &m.host, &m.request_id), m).map_err(|e| format!("{e:#}"))?;
    }
    let res = cmd.and_then(|c| launch(name, c, max_run));
    for m in metas.iter_mut() {
        match &res {
            Ok(id) => {
                m.state = "launched".into();
                m.job_id = Some(*id);
            }
            Err(e) => {
                m.state = "launch_failed".into();
                m.error = Some(cut(&format!("{e:#}"), 200));
            }
        }
        let _ = write_json(&meta_path(ws, &m.host, &m.request_id), m);
    }
    res.map_err(|e| cut(&format!("The job could not be started: {e:#}"), 200))
}

/// `POST /api/host/<host>/gc/run`.
/// One host's cleanup always runs, busy or not (#18543): 409 only while a cleanup of this host is
/// already running or its state cannot be read. The job runs with `--allow-busy`.
pub fn post_run(ws: &Workspace, conn: &Connection, host: &str, body: &Value, session: Option<&str>, launch: Launch) -> Reply {
    if let Some(r) = fleet_needed(ws, host, true, body) {
        return r;
    }
    let hk = host_kinds(ws, host);
    let (kinds, hours) = match host_request(&hk, body, true) {
        Ok(x) => x,
        Err(r) => return r,
    };
    let rid = match request_id(body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    if kinds.iter().any(|k| scope_of(k) == "build_caches") && !confirmed(body) {
        return confirm_required();
    }
    let _one = START.lock().unwrap_or_else(|e| e.into_inner());
    let name = format!("host-gc-apply-{}-{rid}", slug(host));
    // One checked read of everything the decision needs; unreadable is never taken for absent.
    let p = match prior(ws, conn, host, &rid, &name) {
        Ok(p) => p,
        Err(e) => return unreadable(host, &e),
    };
    // The same press sent again (a double tap, a resend, after a restart) is the same cleanup.
    if let Some((m, id)) = p.same {
        if m.kinds != kinds || m.older_than_hours != hours || m.batch_id.is_some() {
            return err(409, "request_id_conflict", "This request id was already used for another cleanup. Press Clean up again.");
        }
        if m.state == "launch_failed" {
            return err(500, "launch_failed", &cut(m.error.as_deref().unwrap_or("The job could not be started."), 200));
        }
        return (200, json!({ "job_id": id, "already_received": true }));
    }
    if let Some(j) = p.named {
        return (200, json!({ "job_id": j.id, "already_received": true }));
    }
    if let Some(r) = busy_reply(p.newest.as_ref(), host) {
        return r;
    }
    let all = steps(is_local(ws, host), &kinds);
    let max_run = host_max_run_for(ws, &all);
    let mut metas = [meta_for(host, &rid, &name, &kinds, hours, None, None, session, max_run, true)];
    match launch_metas(ws, &mut metas, &name, apply_cmd(ws, &[host.to_string()], &kinds, hours, &rid, session, true), max_run, launch) {
        Ok(id) => (200, json!({ "job_id": id, "already_received": false })),
        Err(e) => err(500, "launch_failed", &e),
    }
}

/// `POST /api/host/<host>/gc/plan`: a preview never needs `confirm` and removes nothing.
/// A preview always runs, busy or not (#18543): 409 only while a preview of this host is already
/// being worked out. A #585 preview runs with `--allow-busy`; this host's own kinds alone run the
/// native preview, which takes no host lease.
pub fn post_plan(ws: &Workspace, host: &str, body: &Value, launch: Launch, busy: bool) -> Reply {
    if let Some(r) = fleet_needed(ws, host, true, body) {
        return r;
    }
    let hk = host_kinds(ws, host);
    let (kinds, hours) = match host_request(&hk, body, false) {
        Ok(x) => x,
        Err(r) => return r,
    };
    let engine = kinds.iter().any(|k| k == "scraps" || k == "docker" || k == "build_caches");
    if engine {
        if let Err(r) = fleet_program(ws) {
            return r;
        }
    }
    if busy {
        return err(409, "busy", "A preview is already being worked out for this host.");
    }
    let out = plan_path(ws, host).display().to_string();
    let mut sub: Vec<String> = ["gc", "--plan", "--host", host, "--kinds", &kinds.join(","), "--older-than-hours", &hours.to_string(), "--actor", UI_ACTOR, "--out", &out].iter().map(|s| s.to_string()).collect();
    if wants_cli(ws, Some(host), &kinds, false) {
        sub.push("--allow-busy".into());
    }
    let all = steps(is_local(ws, host), &kinds);
    let max_run = preview_max_run_for(ws, &all);
    match peerswarm_cmd(ws, &sub).and_then(|cmd| launch(&format!("host-gc-plan-{}", slug(host)), cmd, max_run)) {
        Ok(id) => (200, json!({ "job_id": id })),
        Err(e) => err(500, "launch_failed", &format!("The job could not be started: {e:#}")),
    }
}

/// `GET gc/apply` for any configured host.
pub fn get_apply(ws: &Workspace, conn: &Connection, host: &str) -> Reply {
    match newest_run(ws, conn, host) {
        Ok(None) => (200, json!({ "host": host, "state": "never" })),
        Ok(Some(run)) => (200, view(ws, &run, host).to_json(host)),
        Err(e) => unreadable(host, &e),
    }
}

/// `GET gc/audit`: the same row shape on every host, only the fields the page shows.
pub fn get_audit(ws: &Workspace, conn: &Connection, host: &str, limit: i64) -> Reply {
    let rows = match gc::audit(conn, Some(host), limit) {
        Ok(r) => r,
        Err(e) => return err(500, "audit_failed", &cut(&format!("{e:#}"), 200)),
    };
    let rows: Vec<Value> = rows.iter().map(|r| json!({
        "time": r["time"], "host": r["host"], "path": rel_local(ws, r["path"].as_str().unwrap_or("")),
        "bytes": r["bytes"], "kind": cut(r["kind"].as_str().unwrap_or(""), 32), "actor": cut(r["actor"].as_str().unwrap_or(""), 64),
        "result": cut(r["result"].as_str().unwrap_or(""), 200), "forced": r["forced"].as_bool().unwrap_or(false), "event_id": r["event_id"],
    })).collect();
    let mut v = json!({ "host": host, "rows": rows });
    if let Ok(Some(run)) = newest_run(ws, conn, host) {
        let vw = view(ws, &run, host);
        if vw.state == "unknown" {
            v["incomplete_after_job"] = json!(vw.job_id);
        }
    }
    (200, v)
}

// ---------- requests: all hosts ----------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct BatchRow {
    host: String,
    group: Option<String>,
    /// At launch: `queued | busy | skipped | not_applicable | launch_failed`.
    state: String,
    job_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Batch {
    batch_id: String,
    scopes: Vec<String>,
    older_than_hours: u64,
    started_at: String,
    /// `launching` before the launch loop (its rows already written), `launched` after it.
    status: String,
    hosts: Vec<BatchRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconciled_at: Option<String>,
    /// Hosts in use were left out (`skip_busy: true`, the behaviour before #18543); otherwise every
    /// applicable host ran with `--allow-busy`. A record from before the choice existed skipped.
    #[serde(default = "skipped_busy_before")]
    skip_busy: bool,
}

fn skipped_busy_before() -> bool {
    true
}

/// One batch record: `Ok(None)` only when there is none.
fn read_batch(ws: &Workspace, rid: &str) -> Result<Option<Batch>> {
    let Some(v) = read_record(&batch_path(ws, rid))? else { return Ok(None) };
    let b: Batch = serde_json::from_value(v).with_context(|| format!("the record of cleanup {rid} of all hosts is not a batch record"))?;
    if b.batch_id != rid {
        bail!("the record of cleanup {rid} of all hosts names another batch");
    }
    Ok(Some(b))
}

/// Every batch, newest first. One that cannot be read makes the whole answer unreadable.
fn batches(ws: &Workspace) -> Result<Vec<Batch>> {
    let rd = match std::fs::read_dir(dir(ws)) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(anyhow::Error::from(e).context("the cleanup records could not be listed")),
    };
    let mut out = Vec::new();
    for e in rd {
        let name = e.context("the cleanup records could not be listed")?.file_name().to_string_lossy().into_owned();
        let Some(rid) = name.strip_prefix("all-").and_then(|r| r.strip_suffix(".json")) else { continue };
        if let Some(b) = read_batch(ws, rid)? {
            out.push(b);
        }
    }
    out.sort_by(|a, b| b.started_at.cmp(&a.started_at).then(b.batch_id.cmp(&a.batch_id)));
    Ok(out)
}

/// A batch row now: launch-time states as they were, launched hosts from their own cleanup.
fn live_row(ws: &Workspace, conn: &Connection, b: &Batch, r: &BatchRow) -> Value {
    let mut v = json!({ "host": r.host, "group": r.group, "state": r.state, "reason": r.reason, "job_id": r.job_id, "started_at": null,
                        "finished_at": null, "freed_bytes": 0, "removed_total": 0, "kept_total": 0, "failed_total": 0 });
    if let Some(d) = &r.detail {
        v["detail"] = d.clone().into();
    }
    if let Some(e) = &r.error {
        v["error"] = e.clone().into();
    }
    if r.state != "queued" {
        return v;
    }
    let meta = match read_meta(ws, &r.host, &b.batch_id) {
        Ok(m) => m,
        Err(e) => {
            // Not readable: not "never started". Unknown, and the next batch waits.
            v["state"] = "unknown".into();
            v["error"] = cut(&home_rel_text(&format!("{e:#}")), 200).into();
            v["_blocking"] = true.into();
            return v;
        }
    };
    let Some(m) = meta.filter(|m| m.batch_id.as_deref() == Some(b.batch_id.as_str())) else {
        // Metas are written before their job is queued: none means no job was, once the launch is over.
        let launching = b.status == "launching" && secs_since(&b.started_at).is_some_and(|s| s <= LAUNCHING_GRACE_SECS);
        if !launching {
            v["state"] = "launch_failed".into();
            v["error"] = "The server stopped before this host's job was queued. Nothing ran here.".into();
        }
        return v;
    };
    if r.job_id.is_some() && m.job_id.is_some() && r.job_id != m.job_id {
        // The batch and the host's record name different jobs: neither is evidence of the other.
        v["state"] = "unknown".into();
        v["_blocking"] = json!(secs_since(&m.created_at).is_none_or(|s| s <= (m.max_run_secs + RUN_SLACK_SECS) as i64));
        return v;
    }
    let job = match job_for(conn, &m) {
        Ok(j) => j,
        Err(e) => {
            v["state"] = "unknown".into();
            v["error"] = cut(&format!("{e:#}"), 200).into();
            v["_blocking"] = true.into();
            return v;
        }
    };
    let vw = view(ws, &Run { rid: b.batch_id.clone(), meta: Some(m), job }, &r.host);
    v["_blocking"] = json!(vw.blocking);
    let res = vw.result.clone().unwrap_or(Value::Null);
    let status = res["status"].as_str().unwrap_or("");
    v["state"] = match vw.state {
        "launching" | "queued" => "queued",
        "running" => "running",
        "ready" => match status { "ok" | "partial_error" | "unreachable" | "error" => status, _ => "unknown" },
        "skipped" => "skipped",
        "busy" => "busy",
        "failed" if vw.job_id.is_none() => "launch_failed",
        "failed" => "error",
        "not_run" => "not_run",
        _ => "unknown",
    }
    .into();
    if vw.state == "skipped" {
        v["reason"] = res["skip_reason"].clone();
        if let Some(h) = res["skip_holder"].as_str() {
            v["detail"] = cut(h, 80).into();
        }
    }
    // The step running now, or the one that stopped this host.
    let steps = vw.steps.clone().unwrap_or(Value::Null);
    let step = steps.as_array().into_iter().flatten().find(|x| x["status"] == "running")
        .or_else(|| steps.as_array().into_iter().flatten().find(|x| !matches!(x["status"].as_str(), Some("ok" | "partial_error" | "not_run"))));
    if let Some(st) = step {
        v["step"] = json!({ "key": st["key"], "status": st["status"] });
    }
    if status != "ok" || vw.state == "failed" {
        if let Some(w) = res["warnings"].as_array().and_then(|w| w.first()).and_then(|w| w.as_str()) {
            v["error"] = cut(w, 200).into();
        }
    }
    v["job_id"] = json!(vw.job_id);
    v["started_at"] = json!(vw.started_at);
    v["finished_at"] = json!(vw.finished_at);
    for k in ["freed_bytes", "removed_total", "kept_total", "failed_total"] {
        v[k] = json!(res[k].as_u64().unwrap_or(0));
    }
    v["removed_paths"] = json!(res["removed_paths"].as_u64().unwrap_or(0));
    v["removed_containers"] = json!(res["removed_containers"].as_u64().unwrap_or(0));
    v
}

fn batch_json(ws: &Workspace, conn: &Connection, b: &Batch) -> Value {
    let rows: Vec<Value> = b.hosts.iter().map(|r| live_row(ws, conn, b, r)).collect();
    let count = |states: &[&str]| rows.iter().filter(|r| r["state"].as_str().is_some_and(|s| states.contains(&s))).count();
    let sum = |k: &str| rows.iter().map(|r| r[k].as_u64().unwrap_or(0)).sum::<u64>();
    let open = count(&["queued", "running"]) + rows.iter().filter(|r| r["_blocking"] == true && !matches!(r["state"].as_str(), Some("queued" | "running"))).count();
    // A batch whose server stopped before it wrote its rows is over, not launching forever.
    let launching = b.status == "launching" && secs_since(&b.started_at).is_some_and(|s| s <= LAUNCHING_GRACE_SECS);
    let state = if launching { "launching" } else if open > 0 { "running" } else { "finished" };
    let totals = json!({ "hosts": rows.len() - count(&["not_applicable"]), "done": count(&["ok", "partial_error"]), "running": count(&["running"]),
        "queued": count(&["queued"]), "skipped": count(&["skipped", "busy"]),
        "failed": count(&["unreachable", "error", "unknown", "launch_failed", "not_run"]),
        "freed_bytes": sum("freed_bytes"), "removed_paths": sum("removed_paths"), "removed_containers": sum("removed_containers") });
    let rows: Vec<Value> = rows.into_iter().map(|mut r| {
        if let Some(o) = r.as_object_mut() {
            o.remove("removed_paths");
            o.remove("removed_containers");
            o.remove("_blocking");
        }
        r
    }).collect();
    json!({ "batch_id": b.batch_id, "scopes": b.scopes, "older_than_hours": b.older_than_hours, "skip_busy": b.skip_busy, "started_at": b.started_at, "state": state, "totals": totals, "hosts": rows })
}

/// `GET /api/hosts/cleanup`: the newest batch (or `never`), and when each scope last finished.
pub fn get_batch(ws: &Workspace, conn: &Connection) -> Reply {
    if let Err(r) = fleet_program(ws) {
        return r;
    }
    let all = match batches(ws) {
        Ok(b) => b,
        Err(e) => return err(503, "state_unknown", &cut(&home_rel_text(&format!("The cleanup records could not be read: {e:#}")), 200)),
    };
    let Some(newest) = all.first() else { return (200, json!({ "state": "never" })) };
    let mut v = batch_json(ws, conn, newest);
    let mut last = serde_json::Map::new();
    for (i, b) in all.iter().take(30).enumerate() {
        let bj = if i == 0 { v.clone() } else { batch_json(ws, conn, b) };
        if bj["state"] != "finished" {
            continue;
        }
        let finished = bj["hosts"].as_array().into_iter().flatten().filter_map(|r| r["finished_at"].as_str()).max().map(String::from).unwrap_or_else(|| b.started_at.clone());
        for s in &b.scopes {
            last.entry(s.clone()).or_insert_with(|| json!({ "finished_at": finished, "freed_bytes": bj["totals"]["freed_bytes"] }));
        }
        if last.len() == SCOPES.len() {
            break;
        }
    }
    v["last"] = Value::Object(last);
    (200, v)
}

/// `POST /api/hosts/cleanup/run`: one job per host, one serialized job per conflict group (the six
/// Sparks), hosts in use skipped before any job or SSH, hosts already cleaning `busy`.
pub fn post_batch(ws: &Workspace, conn: &Connection, body: &Value, session: Option<&str>, launch: Launch, in_use: InUse) -> Reply {
    let mut scopes: Vec<String> = match &body["scopes"] {
        Value::Array(a) if !a.is_empty() && a.iter().all(|s| s.as_str().is_some_and(|s| SCOPES.contains(&s))) => a.iter().filter_map(|s| s.as_str().map(String::from)).collect(),
        _ => return err(400, "bad_request", "scopes must be a non-empty list of scraps, docker, and build_caches"),
    };
    scopes = SCOPES.iter().filter(|s| scopes.iter().any(|x| x == *s)).map(|s| s.to_string()).collect();
    if body["older_than_hours"].as_u64() != Some(gc::MIN_AGE_HOURS) {
        return err(400, "bad_request", "older_than_hours must be 3 for all hosts");
    }
    let rid = match request_id(body) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let skip_busy = match &body["skip_busy"] {
        Value::Null => false,
        Value::Bool(b) => *b,
        _ => return err(400, "bad_request", "skip_busy must be true or false"),
    };
    if scopes.iter().any(|s| s == "build_caches") && !confirmed(body) {
        return confirm_required();
    }
    if let Err(r) = fleet_program(ws) {
        return r;
    }
    let hours = gc::MIN_AGE_HOURS;
    let _one = START.lock().unwrap_or_else(|e| e.into_inner());
    let all_unreadable = |e: anyhow::Error| err(503, "state_unknown", &cut(&home_rel_text(&format!("The cleanup records could not be read, so nothing was started: {e:#}")), 200));
    let same = match read_batch(ws, &rid) {
        Ok(b) => b,
        Err(e) => return all_unreadable(e),
    };
    if let Some(b) = same {
        if b.scopes != scopes || b.skip_busy != skip_busy {
            return err(409, "request_id_conflict", "This request id was already used for another cleanup. Press Clean up again.");
        }
        return (200, launch_reply(&b, true));
    }
    // An id one host's own cleanup already used is not this batch's.
    for h in fleet_hosts(ws) {
        match read_meta(ws, &h, &rid) {
            Ok(Some(m)) if m.batch_id.as_deref() != Some(rid.as_str()) => {
                return err(409, "request_id_conflict", "This request id was already used for another cleanup. Press Clean up again.");
            }
            Ok(_) => {}
            Err(e) => return all_unreadable(e),
        }
    }
    match batches(ws) {
        Ok(all) => {
            if let Some(b) = all.first() {
                if batch_json(ws, conn, b)["state"] != "finished" {
                    return err(409, "busy", "A cleanup of all hosts is already running.");
                }
            }
        }
        Err(e) => return all_unreadable(e),
    }
    let map = match in_use(&[]) {
        Ok(m) => m,
        Err(e) => return in_use_unreadable(&e),
    };
    let mut batch = Batch { batch_id: rid.clone(), scopes: scopes.clone(), older_than_hours: hours, started_at: now_iso(), status: "launching".into(), hosts: Vec::new(), reconciled_at: None, skip_busy };
    // Which hosts run, and with which kinds; the rest get their row now.
    let mut todo: Vec<(String, Vec<String>, Option<String>)> = Vec::new();
    for h in fleet_hosts(ws) {
        let hk = host_kinds(ws, &h);
        let kinds: Vec<String> = hk.keys.iter().filter(|k| scopes.iter().any(|s| s == scope_of(k))).cloned().collect();
        let u = use_of(&map, &h);
        let mut row = BatchRow { host: h.clone(), group: u.group.clone(), ..Default::default() };
        if kinds.is_empty() {
            row.state = "not_applicable".into();
        } else {
            // One checked read of the host's newest cleanup decides it.
            match newest_run(ws, conn, &h).map(|r| r.map(|r| view(ws, &r, &h))) {
                Err(e) => {
                    // Its records cannot be read: whether it is cleaning is unknown, so it is left alone.
                    row.state = "busy".into();
                    row.reason = Some("state_unknown".into());
                    row.error = Some(cut(&home_rel_text(&format!("{e:#}")), 200));
                }
                Ok(Some(v)) if v.blocking => {
                    row.state = "busy".into();
                    row.job_id = v.job_id;
                }
                // Skipping busy hosts: one in use is left out. Otherwise it runs, busy or not.
                Ok(_) if skip_busy && u.in_use => {
                    row.state = "skipped".into();
                    row.reason = u.reason.clone();
                    row.detail = u.holder.clone();
                }
                Ok(_) => {
                    row.state = "queued".into();
                    todo.push((h.clone(), kinds, u.group.clone()));
                }
            }
        }
        batch.hosts.push(row);
    }
    // Every row is written before any job is queued: a server that stops in the launch loop leaves
    // a batch whose rows and metas say what was started (`reconcile`).
    if let Err(e) = write_json(&batch_path(ws, &rid), &batch) {
        return err(500, "launch_failed", &cut(&format!("The cleanup could not be recorded: {e:#}"), 200));
    }
    // Hosts with no conflict group: a job each. A group: one job, members in config order.
    let mut groups: Vec<(Option<String>, Vec<(String, Vec<String>)>)> = Vec::new();
    for (h, kinds, g) in todo {
        match g.as_ref().and_then(|g| groups.iter_mut().find(|(x, _)| x.as_ref() == Some(g))) {
            Some((_, members)) => members.push((h, kinds)),
            None => groups.push((g, vec![(h, kinds)])),
        }
    }
    for (g, members) in groups {
        let hosts: Vec<String> = members.iter().map(|m| m.0.clone()).collect();
        let name = match &g {
            Some(g) => format!("host-gc-apply-group-{}-{rid}", slug(g)),
            None => format!("host-gc-apply-{}-{rid}", slug(&hosts[0])),
        };
        let mut union: Vec<String> = Vec::new();
        for (_, ks) in &members {
            for k in ks {
                if !union.contains(k) {
                    union.push(k.clone());
                }
            }
        }
        let max_run = members.iter().map(|(h, ks)| host_max_run_for(ws, &steps(is_local(ws, h), ks))).sum::<u64>() + if g.is_some() { RUN_SLACK_SECS } else { 0 };
        // Keep `allow_busy = !skip_busy` for every group (including partially-occupied `sparks`
        // groups under G7): `run_apply` preserves per-host in-use rechecks and bypasses ONLY the
        // coarse `"sparks"` reservation lock when every active `sparks` ticket is narrowed away
        // from that host, never passing `--allow-busy` to bypass engine or host checks.
        let mut metas: Vec<Meta> = members.iter().map(|(h, ks)| meta_for(h, &rid, &name, ks, hours, Some(&rid), g.as_deref(), session, max_run, !skip_busy)).collect();
        let res = launch_metas(ws, &mut metas, &name, apply_cmd(ws, &hosts, &union, hours, &rid, session, !skip_busy), max_run, launch);
        for row in batch.hosts.iter_mut().filter(|r| hosts.contains(&r.host)) {
            match &res {
                Ok(id) => row.job_id = Some(*id),
                Err(e) => {
                    row.state = "launch_failed".into();
                    row.error = Some(e.clone());
                }
            }
        }
    }
    batch.status = "launched".into();
    if let Err(e) = write_json(&batch_path(ws, &rid), &batch) {
        return err(500, "launch_failed", &cut(&format!("The cleanup could not be recorded: {e:#}"), 200));
    }
    (200, launch_reply(&batch, false))
}

fn launch_reply(b: &Batch, again: bool) -> Value {
    json!({ "batch_id": b.batch_id, "scopes": b.scopes, "older_than_hours": b.older_than_hours, "skip_busy": b.skip_busy, "started_at": b.started_at, "already_received": again,
            "hosts": b.hosts.iter().map(|r| {
                let mut v = json!({ "host": r.host, "state": r.state });
                if let Some(id) = r.job_id { v["job_id"] = id.into(); }
                if let Some(g) = &r.group { v["group"] = g.clone().into(); }
                if let Some(x) = &r.reason { v["reason"] = x.clone().into(); }
                if let Some(x) = &r.detail { v["detail"] = x.clone().into(); }
                if let Some(x) = &r.error { v["error"] = x.clone().into(); }
                v
            }).collect::<Vec<_>>() })
}

// ---------- recovery ----------

/// Records what a stopped server left half-written, from facts only (server start and every
/// collect pass; under `START`, so never during a launch): a meta still `launching` gets the job
/// queued under its exact name, or `launch_failed` once no launch can be in progress (no job was
/// queued under its name); a batch still `launching` becomes `launched`, its queued rows taking
/// their metas' job ids or `launch_failed`. Nothing is started or run again. Returns the records changed.
pub fn reconcile(ws: &Workspace, conn: &Connection) -> usize {
    let _one = START.lock().unwrap_or_else(|e| e.into_inner());
    let Ok(rd) = std::fs::read_dir(dir(ws)) else { return 0 };
    let mut n = 0;
    let past_grace = |t: &str| secs_since(t).is_none_or(|s| s > LAUNCHING_GRACE_SECS);
    for e in rd.flatten() {
        if !e.file_name().to_string_lossy().ends_with(".meta.json") {
            continue;
        }
        // Unreadable records are left as they are: never rewritten from a guess.
        let Ok(Some(v)) = read_record(&e.path()) else { continue };
        let Ok(mut m) = serde_json::from_value::<Meta>(v) else { continue };
        if m.state != "launching" || m.job_id.is_some() {
            continue;
        }
        let Ok(found) = job_named(conn, &m.job_name) else { continue };
        if let Some(j) = found {
            m.state = "launched".into();
            m.job_id = Some(j.id);
        } else if past_grace(&m.created_at) {
            m.state = "launch_failed".into();
            m.error = Some("The server stopped before this cleanup's job was queued. Nothing ran.".into());
        } else {
            continue;
        }
        m.reconciled_at = Some(now_iso());
        if write_json(&e.path(), &m).is_ok() {
            n += 1;
        }
    }
    let Ok(all) = batches(ws) else { return n };
    'batch: for mut b in all {
        if b.status != "launching" || !past_grace(&b.started_at) {
            continue;
        }
        for r in b.hosts.iter_mut().filter(|r| r.state == "queued") {
            let Ok(meta) = read_meta(ws, &r.host, &b.batch_id) else { continue 'batch };
            match meta.filter(|m| m.batch_id.as_deref() == Some(b.batch_id.as_str())) {
                // Its meta, settled by the loop above: launched with its job, or launch_failed.
                // One still launching (its own grace not over) leaves the batch for a later pass.
                Some(m) if m.state == "launched" && m.job_id.is_some() => r.job_id = m.job_id,
                Some(m) if m.state == "launch_failed" => {
                    r.state = "launch_failed".into();
                    r.error = Some(m.error.clone().unwrap_or_else(|| "The job could not be started.".into()));
                }
                Some(_) => continue 'batch,
                None => {
                    r.state = "launch_failed".into();
                    r.error = Some("The server stopped before this host's job was queued. Nothing ran here.".into());
                }
            }
        }
        b.status = "launched".into();
        b.reconciled_at = Some(now_iso());
        if write_json(&batch_path(ws, &b.batch_id), &b).is_ok() {
            n += 1;
        }
    }
    n
}

// ---------- the snapshot section ----------

/// The most one host's `host_cleanup` entry may take, in bytes of JSON.
pub const HOST_SECTION_MAX: usize = 320;

/// One host's cleanup state, uncapped: what `host_cleanup` holds for it before its byte cap. An
/// unreadable in-use source (`map` is `Err`) makes the host in use, never free.
fn cleanup_entry(ws: &Workspace, conn: &Connection, h: &str, map: &std::result::Result<InUseMap, String>, records: &Records) -> Value {
    let hk = host_kinds(ws, h);
    let u = match map {
        Ok(m) => use_of(m, h),
        Err(_) => HostUse { in_use: true, reason: Some("in_use_unknown".into()), holder: None, group: None },
    };
    let mut v = json!({ "supported": true, "scopes": hk.scopes(), "state": "idle", "in_use": u.in_use });
    if u.in_use {
        v["in_use_reason"] = json!(u.reason);
        v["in_use_holder"] = json!(u.holder.as_deref().map(|x| cut(x, 80)));
    }
    if let Some(stores) = hk.kinds.iter().find(|k| k["key"] == "build_caches").and_then(|k| k["stores"].as_array()) {
        v["stores"] = Value::Array(stores.iter().take(8).cloned().collect());
    }
    let run = match newest_run_in(ws, conn, h, records) {
        Ok(r) => r,
        Err(_) => {
            // Its records cannot be read: shown in use, so nothing is offered there.
            v["in_use"] = true.into();
            v["in_use_reason"] = "state_unknown".into();
            None
        }
    };
    if let Some(run) = run {
        let vw = view(ws, &run, h);
        if vw.state == "unknown" && vw.blocking {
            // Whether its last cleanup still runs is not known: in use, so nothing is offered there.
            v["in_use"] = true.into();
            v["in_use_reason"] = "state_unknown".into();
        } else if vw.active() {
            v["state"] = if vw.state == "running" { "running" } else { "queued" }.into();
            v["running_scopes"] = json!(vw.scopes);
            v["job_id"] = json!(vw.job_id);
            v["started_at"] = json!(vw.started_at.clone().or_else(|| run.meta.as_ref().map(|m| m.created_at.clone())));
            v["older_than_hours"] = json!(vw.older_than_hours);
            v["batch_id"] = json!(vw.batch_id);
        }
    }
    v
}

/// `host_cleanup`: one key per configured host, with or without telemetry (RFC 3.1). An unreadable
/// in-use source makes every host in use, never free.
pub fn snapshot_section(ws: &Workspace, conn: &Connection, map: std::result::Result<InUseMap, String>) -> Value {
    let mut out = serde_json::Map::new();
    let records = Records::load(ws);
    for h in fleet_hosts(ws) {
        let mut v = cleanup_entry(ws, conn, &h, &map, &records);
        // At most HOST_SECTION_MAX bytes a host, by bytes: the store names go first, then the
        // holder's words are cut by bytes, then the holder and the started time go.
        let size = |v: &Value| serde_json::to_vec(v).map_or(usize::MAX, |b| b.len());
        if size(&v) > HOST_SECTION_MAX {
            if let Some(o) = v.as_object_mut() {
                o.remove("stores");
            }
        }
        if size(&v) > HOST_SECTION_MAX {
            if let Some(holder) = v["in_use_holder"].as_str().map(String::from) {
                let over = size(&v) - HOST_SECTION_MAX;
                let mut keep = holder.len().saturating_sub(over + 3);
                while keep > 0 && !holder.is_char_boundary(keep) {
                    keep -= 1;
                }
                v["in_use_holder"] = if keep >= 8 { format!("{}…", &holder[..keep]).into() } else { Value::Null };
            }
        }
        for k in ["in_use_holder", "started_at", "batch_id"] {
            if size(&v) > HOST_SECTION_MAX {
                if let Some(o) = v.as_object_mut() {
                    o.remove(k);
                }
            }
        }
        out.insert(h, v);
    }
    Value::Object(out)
}

/// One host's cleanup state for `GET /api/hosts` and the host detail replies: the uncapped
/// `host_cleanup` entry plus `cleanup_in_progress` (`true` while a cleanup of the host is queued or
/// running, `null` when that is not known because its records cannot be read, else `false`) and
/// `age_s` (seconds since that cleanup started, only while one is in progress). `in_use` with
/// `in_use_reason` and `in_use_holder` says why Clean up all hosts with `skip_busy` would skip it.
pub fn cleanup_status(ws: &Workspace, conn: &Connection, host: &str, map: &std::result::Result<InUseMap, String>) -> Value {
    cleanup_status_in(ws, conn, host, map, &Records::load(ws))
}

fn cleanup_status_in(ws: &Workspace, conn: &Connection, host: &str, map: &std::result::Result<InUseMap, String>, records: &Records) -> Value {
    let mut v = cleanup_entry(ws, conn, host, map, records);
    let in_progress = matches!(v["state"].as_str(), Some("running" | "queued"));
    v["cleanup_in_progress"] = if in_progress {
        true.into()
    } else if v["in_use_reason"] == "state_unknown" {
        Value::Null
    } else {
        false.into()
    };
    v["age_s"] = if in_progress { json!(v["started_at"].as_str().and_then(secs_since).map(|s| s.max(0))) } else { Value::Null };
    v
}

/// `cleanup_status` for every configured host, keyed by host, from one read of the in-use source
/// and one listing of the cleanup records folder.
pub fn cleanup_statuses(ws: &Workspace, conn: &Connection) -> serde_json::Map<String, Value> {
    let map = live_in_use(ws, &[]).map_err(|e| format!("{e:#}"));
    let records = Records::load(ws);
    fleet_hosts(ws).into_iter().map(|h| {
        let v = cleanup_status_in(ws, conn, &h, &map, &records);
        (h, v)
    }).collect()
}

/// The `GET /api/hosts` body: the telemetry entries, each configured host's with its `cleanup`
/// (`cleanup_status`), and `host_cleanup` for every configured host.
pub fn hosts_api_body<T: Serialize>(ws: &Workspace, conn: &Connection, telemetry: Vec<T>, generated_at: String) -> Value {
    let cleanup = cleanup_statuses(ws, conn);
    let hosts: Vec<Value> = telemetry
        .iter()
        .map(|t| {
            let mut v = serde_json::to_value(t).unwrap_or(Value::Null);
            let name = v["host"].as_str().and_then(|h| resolve_host(ws, h));
            if let Some(c) = name.and_then(|h| cleanup.get(&h)) {
                v["cleanup"] = c.clone();
            }
            v
        })
        .collect();
    json!({ "hosts": hosts, "host_cleanup": cleanup, "generated_at": generated_at })
}

// ---------- remote storage (`peerswarm disk --scan-out FILE --host <h>`) ----------

/// The cache root on another host, derived the way this workspace derives its own: the remote
/// checkout (`remote_repo`, default `~/Developer/<project>`), its state folder, its caches folder.
fn remote_cache_root(ws: &Workspace, host: &str) -> Result<String> {
    let r = ws.config.remote_hosts.iter().find(|r| r.host == host).context("not a configured remote host")?;
    let repo = r.remote_repo.clone().unwrap_or_else(|| format!("~/Developer/{}", ws.config.project.name));
    let rel = |p: &Path, base: &Path, or: &str| p.strip_prefix(base).ok().map(|r| r.display().to_string()).filter(|r| !r.is_empty()).unwrap_or_else(|| or.to_string());
    let state = rel(&ws.state_dir, &ws.repo_root, ws.config.project.state_dir.trim_matches('/'));
    let caches = rel(&ws.caches_dir, &ws.state_dir, "caches");
    let root = format!("{}/{}/{}", repo.trim_end_matches('/'), state.trim_matches('/'), caches.trim_matches('/'));
    if root.chars().any(|c| c.is_control()) {
        bail!("remote_repo for {host} has control characters");
    }
    Ok(root)
}

fn scan_script(root_quoted: &str) -> String {
    format!(
        "R={root_quoted}; cd \"$R\" 2>/dev/null || {{ echo '@@noroot'; exit 0; }}; \
         N='nice -n 19'; command -v ionice >/dev/null 2>&1 && N=\"$N ionice -c 3\"; \
         echo '@@df'; df -B1 --output=size,avail . | tail -n 1; \
         echo '@@du'; set --; for d in builds/*/; do [ -d \"$d\" ] && set -- \"$@\" \"$d\"; done; \
         for d in */; do [ -d \"$d\" ] && [ \"$d\" != builds/ ] && set -- \"$@\" \"$d\"; done; \
         [ $# -gt 0 ] && $N du -s -B1 -- \"$@\" 2>/dev/null; \
         echo '@@mt'; for d in */; do [ -d \"$d\" ] && printf '%s\\t%s\\n' \"$(stat -c %Y -- \"$d\" 2>/dev/null)\" \"$d\"; done; true; \
         echo '@@docker'; docker ps --format '{{{{.Names}}}}\\t{{{{.Image}}}}\\t{{{{.Status}}}}' 2>/dev/null || echo '@@nodocker'; echo '@@end'"
    )
}

fn store_kind(name: &str) -> Option<&'static str> {
    match name {
        "builds" | "wip-run" => Some("scraps"),
        "kache" | "sccache" | "jit" | "cargo-home" | "cargo-home-x86_64" | "export-cache" => Some("build_caches"),
        _ => None,
    }
}

/// The scan's output as the storage file (sizes, disk, containers).
fn parse_scan(host: &str, root: &str, out: &str, secs: u64) -> Result<Value> {
    if out.contains("@@noroot") {
        bail!("{host} has no cache folder at {}", home_rel(root));
    }
    if !out.contains("@@end") {
        bail!("the scan of {host} did not finish");
    }
    let mut sec = "";
    let mut disk = Value::Null;
    let mut builds: Vec<(String, u64)> = Vec::new();
    let mut top: BTreeMap<String, u64> = BTreeMap::new();
    let mut mtimes: BTreeMap<String, i64> = BTreeMap::new();
    let mut containers: Option<Vec<Value>> = Some(Vec::new());
    for line in out.lines() {
        if let Some(s) = line.strip_prefix("@@") {
            sec = match s { "df" => "df", "du" => "du", "mt" => "mt", "docker" => "docker", "nodocker" => { containers = None; "" } _ => "" };
            continue;
        }
        match sec {
            "df" => {
                let n: Vec<u64> = line.split_whitespace().filter_map(|x| x.parse().ok()).collect();
                if n.len() == 2 {
                    disk = json!({ "path": home_rel(root), "total_bytes": n[0], "free_bytes": n[1] });
                }
            }
            "du" => {
                if let Some((b, p)) = line.split_once('\t') {
                    let Ok(b) = b.trim().parse::<u64>() else { continue };
                    let p = p.trim_end_matches('/');
                    match p.strip_prefix("builds/") {
                        Some(name) => builds.push((cut(name, 120), b)),
                        None => {
                            top.insert(cut(p, 120), b);
                        }
                    }
                }
            }
            "mt" => {
                if let Some((t, p)) = line.split_once('\t') {
                    if let Ok(t) = t.trim().parse::<i64>() {
                        mtimes.insert(p.trim_end_matches('/').to_string(), t);
                    }
                }
            }
            "docker" => {
                let mut f = line.split('\t');
                if let (Some(n), Some(c)) = (f.next().filter(|n| !n.is_empty()), containers.as_mut()) {
                    if c.len() < 200 {
                        c.push(json!({ "name": cut(n, 120), "image": cut(f.next().unwrap_or(""), 120), "status": cut(f.next().unwrap_or(""), 80) }));
                    }
                }
            }
            _ => {}
        }
    }
    let iso = |t: Option<&i64>| t.and_then(|t| chrono::DateTime::<chrono::Utc>::from_timestamp(*t, 0)).map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    let mut cats: Vec<Value> = top.iter().map(|(name, b)| json!({ "key": name, "label": name, "path": name, "bytes": b, "entries": 1, "group": false,
        "newest_mtime": iso(mtimes.get(name)), "gc_kind": store_kind(name), "largest": [] })).collect();
    if !builds.is_empty() || mtimes.contains_key("builds") {
        builds.sort_by(|a, b| b.1.cmp(&a.1));
        cats.push(json!({ "key": "builds", "label": "builds", "path": "builds", "bytes": builds.iter().map(|x| x.1).sum::<u64>(), "entries": builds.len(), "group": true,
            "newest_mtime": iso(mtimes.get("builds")), "gc_kind": "scraps", "largest": builds.iter().take(5).map(|(n, b)| json!({ "name": n, "bytes": b })).collect::<Vec<_>>() }));
    }
    cats.sort_by_key(|c| std::cmp::Reverse(c["bytes"].as_u64().unwrap_or(0)));
    cats.truncate(60);
    Ok(json!({ "host": host, "measured_at": now_iso(), "duration_secs": secs, "disk": disk, "categories": cats, "containers": containers }))
}

/// Measures another host: re-checks in-use first (on a skip the cached numbers stay and only the
/// skip is recorded), then one `ssh` with a fixed low-priority command; no remote binary.
pub fn scan_remote(ws: &Workspace, host: &str, out: &Path, in_use: InUse, ssh: &str, allow_busy: bool) -> Result<()> {
    let host = resolve_host(ws, host).filter(|h| !is_local(ws, h)).with_context(|| format!("disk --host {host}: not a configured remote host"))?;
    let root = remote_cache_root(ws, &host)?;
    let skipped = |u: HostUse| -> Result<()> {
        let mut v = read_json(out).unwrap_or_else(|| json!({ "host": host }));
        v["skip_reason"] = json!(u.reason.as_deref().unwrap_or("in_use_unknown"));
        v["skipped_at"] = now_iso().into();
        write_json(out, &v)
    };
    // The scan runs under the same reservation as a cleanup of this host, unless it runs while
    // busy (one read-only `du` over SSH).
    let mut conn = crate::db::open_workspace_db(ws)?;
    let r = if allow_busy {
        None
    } else {
        match reserve(ws, &mut conn, &host, NATIVE_STEP_SECS + 60, "host-storage", &format!("host-storage-{}", slug(&host)), in_use)? {
            Reserve::Held(r) => Some(r),
            Reserve::Refused(u) => return skipped(u),
        }
    };
    let scanned = (|| -> Result<Value> {
        let started = Instant::now();
        let mut cmd = std::process::Command::new(ssh);
        cmd.args(["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "--", &host, &scan_script(&gc::shell_quote_remote_path(&root))]);
        let o = gc::output_within(cmd, Duration::from_secs(NATIVE_STEP_SECS))?;
        if !o.status.success() {
            bail!("ssh to {host} failed ({}): {}", o.status, cut(&home_rel_text(&String::from_utf8_lossy(&o.stderr)), 200));
        }
        parse_scan(&host, &root, &String::from_utf8_lossy(&o.stdout), started.elapsed().as_secs())
    })();
    if let Some(r) = r {
        release(&mut conn, r);
    }
    write_json(out, &scanned?)
}

/// `GET storage` for another host: the cached scan, how fresh it is, and the last refused refresh.
pub fn storage_view(ws: &Workspace, conn: &Connection, host: &str, file: Option<Value>, job_state: &'static str, job_id: Option<i64>) -> Value {
    let skipped = file.as_ref().and_then(|f| {
        let at = f["skipped_at"].as_str()?;
        // A new measurement rewrites the whole file, so a skip still in it is newer than its numbers.
        (f["measured_at"].as_str().unwrap_or("") <= at).then(|| f["skip_reason"].clone())
    });
    let mut v = file.unwrap_or_else(|| json!({}));
    if let Some(o) = v.as_object_mut() {
        o.remove("skipped_at");
        o.remove("skip_reason");
    }
    v["host"] = host.into();
    v["supported"] = true.into();
    v["state"] = job_state.into();
    v["job_id"] = job_id.into();
    if let (Some(reason), "ready") = (skipped, job_state) {
        v["state"] = "skipped".into();
        v["skip_reason"] = reason;
    }
    let measured = v["measured_at"].as_str().map(String::from);
    let mut stale = None;
    if let Some(m) = &measured {
        // Display only: records that cannot be read leave the numbers as measured.
        let cleaned = newest_run(ws, conn, host).ok().flatten().and_then(|r| {
            let vw = view(ws, &r, host);
            vw.finished_at.filter(|f| f > m && vw.result.as_ref().is_some_and(|x| x["freed_bytes"].as_u64().unwrap_or(0) > 0 || x["removed_total"].as_u64().unwrap_or(0) > 0))
        });
        if cleaned.is_some() {
            stale = Some("cleanup_since");
        } else if secs_since(m).is_some_and(|s| s > 24 * 3600) {
            stale = Some("older_than_24h");
        }
    }
    v["stale"] = stale.is_some().into();
    if let Some(s) = stale {
        v["stale_reason"] = s.into();
    }
    v
}

#[cfg(test)]
#[path = "host_gc_tests.rs"]
mod tests;
