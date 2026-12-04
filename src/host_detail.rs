//! Host Detail (#214): folder sizes and cleanup for the dashboard's host page.
//!
//! Anything slow (sizing folders, the cleanup preview, the cleanup itself) runs as a durable job
//! that writes one JSON file under `work/data`. The endpoints only queue those jobs and read the
//! files, so no request waits and there is no schema change. Cleanup runs #73's `peerswarm gc`
//! and nothing else; like #73 it works on this host only.

use crate::config::Workspace;
use crate::gc;
use crate::models::now_iso;
use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;

/// Starts a durable job (name, command, max run seconds) and returns its id. Tests pass a fake.
pub type Launch<'a> = &'a mut dyn FnMut(&str, Vec<String>, u64) -> Result<i64>;

/// The real launcher: a local `peerswarm job` with no lock, so it pauses nothing.
pub fn launch_job(ws: &Workspace, conn: &Connection, name: &str, command: Vec<String>, max_run: u64) -> Result<i64> {
    let args = crate::jobs::RunJobArgs {
        name: name.to_string(), peer_id: None, host: None, lane: None, colab: None, item_id: None,
        workdir: Some(ws.repo_root.clone()), locks: Vec::new(), exclusive: false, max_run: Some(max_run),
        brief_path: None, notify_master: false, sync: false, sync_slug: None, retried_from_job_id: None, command,
    };
    Ok(crate::jobs::run_job(ws, conn, args)?.id)
}

type Reply = (u16, Value);

/// Each of these jobs is stopped after 30 minutes (`--max-run`), so a stuck one cannot block the next.
const MAX_RUN_SECS: u64 = 1800;
/// A cleanup runs only against a preview made in the last 15 minutes.
const PREVIEW_MAX_AGE_SECS: i64 = 900;
/// One request at a time looks for a running job and starts one. There is one server process, so
/// two presses (a double tap, two tabs) cannot both find nothing running and both start a job.
static START: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn err(status: u16, code: &str, msg: &str) -> Reply {
    (status, json!({ "error": msg, "code": code }))
}

/// Job names and file names take the host name with only `[A-Za-z0-9_-]` (what a job name keeps).
fn slug(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' }).collect()
}

/// `Ok(name)` for this host, `Err(reply)` for another configured host (409) or an unknown one (404).
fn local_host(ws: &Workspace, host: &str) -> std::result::Result<String, Reply> {
    if host != "local" {
        if let Ok(name) = gc::check_host(ws, Some(host)) {
            return Ok(name);
        }
    }
    if ws.config.remote_hosts.iter().any(|r| r.host == host) {
        return Err(err(409, "host_not_local", "Storage sizes and cleanup work on the dashboard's own host only for now."));
    }
    Err(err(404, "unknown_host", "No such host."))
}

fn storage_file(ws: &Workspace, host: &str) -> PathBuf {
    ws.work_dir.join("data").join("host-storage").join(format!("{}.json", slug(host)))
}

fn gc_file(ws: &Workspace, host: &str, what: &str) -> PathBuf {
    ws.work_dir.join("data").join("host-gc").join(format!("{}-{what}.json", slug(host)))
}

fn read_json(path: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

struct Job {
    id: i64,
    name: String,
    active: bool,
    failed: bool,
    started_at: String,
}

/// The newest job whose name is `name`, or starts with it when `prefix`.
fn last_job(conn: &Connection, name: &str, prefix: bool) -> Option<Job> {
    conn.query_row(
        "SELECT id, name, status, started_at FROM jobs
          WHERE (?2 = 0 AND name = ?1) OR (?2 = 1 AND substr(name, 1, length(?1)) = ?1)
          ORDER BY id DESC LIMIT 1",
        params![name, prefix as i64],
        |r| {
            let status: String = r.get(2)?;
            Ok(Job {
                id: r.get(0)?,
                name: r.get(1)?,
                active: !matches!(status.as_str(), "succeeded" | "failed" | "stopped"),
                failed: status != "succeeded",
                started_at: r.get(3)?,
            })
        },
    )
    .optional()
    .ok()
    .flatten()
}

/// A job result: `running` while its job is, `ready` with the file, `failed` when the newest job
/// failed after the file was written (the older result is still returned), else `never`.
fn job_state(job: Option<&Job>, file: Option<&Value>, written_at: &str) -> &'static str {
    match (job, file) {
        (Some(j), _) if j.active => "running",
        (Some(j), Some(f)) if j.failed && f[written_at].as_str().unwrap_or("") < j.started_at.as_str() => "failed",
        (Some(j), None) if j.failed => "failed",
        (_, Some(_)) => "ready",
        _ => "never",
    }
}

/// `GET /api/host/<host>/<what>`: storage | gc/plan | gc/apply | gc/audit.
pub fn get(ws: &Workspace, conn: &Connection, host: &str, what: &str, limit: Option<i64>) -> Reply {
    let host = match local_host(ws, host) {
        Ok(h) => h,
        // Another configured host has no sizes yet: say so, so the page can show that plainly.
        Err((409, _)) if what == "storage" => return (200, json!({ "host": host, "supported": false, "state": "unsupported" })),
        Err(reply) => return reply,
    };
    let h = slug(&host);
    match what {
        "storage" => {
            let job = last_job(conn, &format!("host-storage-{h}"), false);
            let file = read_json(&storage_file(ws, &host));
            let state = job_state(job.as_ref(), file.as_ref(), "measured_at");
            let mut v = file.unwrap_or_else(|| json!({}));
            v["host"] = host.into();
            v["supported"] = true.into();
            v["state"] = state.into();
            v["job_id"] = job.map(|j| j.id).into();
            (200, v)
        }
        "gc/plan" => {
            let job = last_job(conn, &format!("host-gc-plan-{h}"), false);
            let file = read_json(&gc_file(ws, &host, "plan"));
            let state = job_state(job.as_ref(), file.as_ref(), "generated_at");
            (200, json!({ "host": host, "state": state, "job_id": job.map(|j| j.id), "plan": file, "kinds": gc::KINDS }))
        }
        "gc/apply" => {
            let prefix = format!("host-gc-apply-{h}-");
            let Some(job) = last_job(conn, &prefix, true) else {
                return (200, json!({ "host": host, "state": "never" }));
            };
            let request_id = job.name[prefix.len()..].to_string();
            let result = read_json(&gc_file(ws, &host, &format!("apply-{request_id}")));
            let state = if job.active { "running" } else if job.failed || result.is_none() { "failed" } else { "ready" };
            (200, json!({ "host": host, "state": state, "job_id": job.id, "request_id": request_id, "result": result }))
        }
        "gc/audit" => match gc::audit(conn, Some(&host), limit.unwrap_or(20).clamp(1, 100)) {
            Ok(rows) => (200, json!({ "host": host, "rows": rows })),
            Err(e) => err(500, "audit_failed", &format!("{e:#}")),
        },
        _ => err(404, "not_found", "No such host page."),
    }
}

/// The kinds and age of a cleanup request, checked by #73's own parser.
fn gc_request(body: &Value, need_kinds: bool) -> std::result::Result<(String, String), Reply> {
    let raw: Vec<String> = match &body["kinds"] {
        Value::Null => Vec::new(),
        Value::Array(a) if a.iter().all(|k| k.is_string()) => a.iter().map(|k| k.as_str().unwrap_or("").to_string()).collect(),
        _ => return Err(err(400, "bad_request", "kinds must be a list of names")),
    };
    let kinds = gc::parse_kinds(&raw).map_err(|e| err(400, "bad_request", &e.to_string()))?;
    let kinds: Vec<&str> = if kinds.is_empty() && !need_kinds { gc::KINDS.to_vec() } else { gc::KINDS.iter().copied().filter(|k| kinds.contains(k)).collect() };
    if kinds.is_empty() {
        return Err(err(400, "bad_request", "choose at least one kind to remove"));
    }
    let days = match &body["older_than_days"] {
        Value::Null => 14,
        d => d.as_u64().filter(|d| (1..=365).contains(d)).ok_or_else(|| err(400, "bad_request", "older_than_days must be 1 to 365"))?,
    };
    Ok((kinds.join(","), days.to_string()))
}

/// `POST /api/host/<host>/<what>`: storage/refresh | gc/plan | gc/apply. The caller is already a
/// signed-in operator. `session` is an opaque id for the audit row, never a token.
pub fn post(ws: &Workspace, conn: &Connection, host: &str, what: &str, body: &Value, session: Option<&str>, launch: Launch) -> Reply {
    let host = match local_host(ws, host) {
        Ok(h) => h,
        Err(reply) => return reply,
    };
    let h = slug(&host);
    let _one_at_a_time = START.lock().unwrap_or_else(|e| e.into_inner());
    let base = |sub: &[&str]| -> Result<Vec<String>> {
        Ok([crate::jobs::resolve_peerswarm_exe()?, "--root".into(), ws.repo_root.display().to_string()].into_iter().chain(sub.iter().map(|s| s.to_string())).collect())
    };
    let queued = |r: Result<i64>| match r {
        Ok(id) => (200, json!({ "job_id": id })),
        Err(e) => err(500, "launch_failed", &format!("The job could not be started: {e:#}")),
    };
    match what {
        "storage/refresh" => {
            let name = format!("host-storage-{h}");
            if let Some(j) = last_job(conn, &name, false).filter(|j| j.active) {
                return (200, json!({ "job_id": j.id, "already_running": true }));
            }
            let out = storage_file(ws, &host).display().to_string();
            queued(base(&["disk", "--scan-out", &out]).and_then(|cmd| launch(&name, cmd, MAX_RUN_SECS)))
        }
        "gc/plan" => {
            let (kinds, days) = match gc_request(body, false) {
                Ok(x) => x,
                Err(reply) => return reply,
            };
            let name = format!("host-gc-plan-{h}");
            if last_job(conn, &name, false).is_some_and(|j| j.active) {
                return err(409, "busy", "A preview is already being worked out for this host.");
            }
            let out = gc_file(ws, &host, "plan").display().to_string();
            queued(base(&["gc", "--plan", "--host", &host, "--kinds", &kinds, "--older-than-days", &days, "--out", &out]).and_then(|cmd| launch(&name, cmd, MAX_RUN_SECS)))
        }
        "gc/apply" => {
            let (kinds, days) = match gc_request(body, true) {
                Ok(x) => x,
                Err(reply) => return reply,
            };
            let rid = body["request_id"].as_str().unwrap_or("");
            if !(8..=40).contains(&rid.len()) || !rid.chars().all(|c| c.is_ascii_alphanumeric()) {
                return err(400, "bad_request", "request_id must be 8 to 40 letters and digits");
            }
            let name = format!("host-gc-apply-{h}-{rid}");
            // The same press sent twice never starts a second cleanup.
            if let Some(j) = last_job(conn, &name, false) {
                return (200, json!({ "job_id": j.id, "already_received": true }));
            }
            if last_job(conn, &format!("host-gc-apply-{h}-"), true).is_some_and(|j| j.active) {
                return err(409, "busy", "A cleanup is already running on this host.");
            }
            // Only against the preview the operator is looking at: the saved one, for these kinds and this
            // age, made in the last 15 minutes. The job gets its own copy, so a later preview cannot change it.
            let plan_job = last_job(conn, &format!("host-gc-plan-{h}"), false);
            if plan_job.as_ref().is_some_and(|j| j.active) {
                return err(409, "preview_running", "A preview is still being worked out. Wait for it, then remove.");
            }
            let plan_path = gc_file(ws, &host, "plan");
            let Some(plan) = read_json(&plan_path) else {
                return err(409, "preview_missing", "There is no preview for this host. Preview first, then remove.");
            };
            let plan_kinds: Vec<&str> = gc::KINDS.iter().copied().filter(|k| plan["categories"].get(*k).is_some()).collect();
            let made = plan["generated_at"].as_str().unwrap_or("");
            if plan["host"] != host.as_str() || plan_kinds.join(",") != kinds || plan["older_than_days"].as_u64().map(|d| d.to_string()).as_deref() != Some(days.as_str()) {
                return err(409, "preview_mismatch", "The preview is for other choices. Preview these choices first, then remove.");
            }
            if body["previewed_at"].as_str() != Some(made) || made.is_empty() {
                return err(409, "preview_changed", "The preview has changed since this page showed it. Look at the new preview, then remove.");
            }
            let age = chrono::DateTime::parse_from_rfc3339(made).map(|t| (chrono::Utc::now() - t.with_timezone(&chrono::Utc)).num_seconds());
            if !matches!(age, Ok(a) if (-60..=PREVIEW_MAX_AGE_SECS).contains(&a)) {
                return err(409, "preview_stale", "The preview is more than 15 minutes old. Preview again, then remove.");
            }
            let frozen = gc_file(ws, &host, &format!("apply-{rid}.plan"));
            let (out, frozen) = (gc_file(ws, &host, &format!("apply-{rid}")).display().to_string(), frozen.display().to_string());
            let mut cmd = match base(&["gc", "--apply", "--from-plan", &frozen, "--host", &host, "--kinds", &kinds, "--older-than-days", &days, "--actor", "operator-ui", "--out", &out]) {
                Ok(cmd) => cmd,
                Err(e) => return queued(Err(e)),
            };
            if let Err(e) = std::fs::copy(&plan_path, &frozen) {
                return err(500, "launch_failed", &format!("The preview could not be kept for the cleanup: {e}"));
            }
            if let Some(s) = session {
                cmd.extend(["--session".to_string(), s.to_string()]);
            }
            queued(launch(&name, cmd, MAX_RUN_SECS))
        }
        _ => err(404, "not_found", "No such host action."),
    }
}

/// Splits `/api/host/<host>/<what>`.
pub fn route(path: &str) -> Option<(String, &str)> {
    let (host, what) = path.strip_prefix("/api/host/")?.split_once('/')?;
    let ok = !host.is_empty() && host.len() <= 64 && host.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c));
    ok.then(|| (host.to_string(), what))
}

// ---------- the storage scan (`peerswarm disk --scan-out <file>`, run as a job) ----------

fn child_dirs(dir: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .map(|rd| rd.flatten().filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false)).map(|e| e.path()).collect())
        .unwrap_or_default();
    out.sort();
    out
}

fn mtime_iso(p: &Path) -> Option<String> {
    let t = std::fs::symlink_metadata(p).ok()?.modified().ok()?;
    Some(chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// Sizes every path in one `du` run. One run counts a file with several hard links once, in the first
/// path that has it, so rows never count the same file twice (kache links into builds and worktrees).
fn du_once(paths: &[PathBuf]) -> std::collections::HashMap<PathBuf, u64> {
    let mut sizes = std::collections::HashMap::new();
    if paths.is_empty() {
        return sizes;
    }
    // du exits non-zero when it could not read something; what it did print is still used.
    if let Ok(out) = Command::new("du").args(["-s", "-B1", "--"]).args(paths).output() {
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some((bytes, path)) = line.split_once('\t') {
                if let Ok(b) = bytes.trim().parse::<u64>() {
                    sizes.insert(PathBuf::from(path), b);
                }
            }
        }
    }
    sizes
}

/// One row of the breakdown. A group (many folders) also names its largest members.
struct Row {
    key: &'static str,
    label: &'static str,
    shown: PathBuf,
    paths: Vec<PathBuf>,
    group: bool,
    gc_kind: Option<&'static str>,
}

fn category(r: &Row, sizes: &std::collections::HashMap<PathBuf, u64>) -> Value {
    let mut sized: Vec<(String, u64)> = r
        .paths
        .iter()
        .map(|p| (p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default(), sizes.get(p).copied().unwrap_or(0)))
        .collect();
    let bytes: u64 = sized.iter().map(|x| x.1).sum();
    sized.sort_by(|a, b| b.1.cmp(&a.1));
    let first = r.paths.first();
    let entries = if r.group { r.paths.len() } else { first.map(|p| std::fs::read_dir(p).map(|rd| rd.count()).unwrap_or(0)).unwrap_or(0) };
    let newest = if r.group { r.paths.iter().filter_map(|p| mtime_iso(p)).max() } else { first.and_then(|p| child_dirs(p).iter().chain([p]).filter_map(|c| mtime_iso(c)).max()) };
    let largest: Vec<Value> = if r.group { sized.iter().take(5).map(|(n, b)| json!({ "name": n, "bytes": b })).collect() } else { Vec::new() };
    json!({ "key": r.key, "label": r.label, "path": r.shown.display().to_string(), "bytes": bytes, "entries": entries,
            "group": r.group, "newest_mtime": newest, "gc_kind": r.gc_kind, "largest": largest })
}

fn disk_of(path: &Path) -> Value {
    use std::os::unix::ffi::OsStrExt;
    let Ok(c) = std::ffi::CString::new(path.as_os_str().as_bytes()) else { return Value::Null };
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return Value::Null;
    }
    let unit = s.f_frsize as u64;
    json!({ "path": path.display().to_string(), "total_bytes": s.f_blocks as u64 * unit, "free_bytes": s.f_bavail as u64 * unit })
}

/// Running containers (name, image, status), or null when docker cannot be asked.
fn containers(docker: &str) -> Value {
    match Command::new(docker).args(["ps", "--format", "{{.Names}}\t{{.Image}}\t{{.Status}}"]).output() {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .lines()
            .filter_map(|l| {
                let mut f = l.split('\t');
                Some(json!({ "name": f.next().filter(|n| !n.is_empty())?, "image": f.next().unwrap_or(""), "status": f.next().unwrap_or("") }))
            })
            .collect::<Vec<_>>()
            .into(),
        _ => Value::Null,
    }
}

/// Sizes PeerSwarm's folders on this host and writes the result to `out` (atomically). Read-only
/// otherwise. It lowers its own priority and takes no lock.
pub fn scan(ws: &Workspace, out: &Path, docker: &str, home: Option<&Path>) -> Result<()> {
    unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 19) };
    let started = std::time::Instant::now();
    let host = gc::check_host(ws, None)?;
    let caches = &ws.caches_dir;
    // In this order: a file linked from several folders is counted in the first row that has it.
    let named = [("kache", Some("kache")), ("sccache", None), ("cargo-home", None), ("jit", None), ("builds", Some("builds"))];
    let mut rows: Vec<Row> = named
        .iter()
        .map(|(name, kind)| (caches.join(name), *name, *kind))
        .filter(|(p, _, _)| p.is_dir())
        .map(|(p, name, kind)| Row { key: name, label: name, shown: p.clone(), paths: vec![p], group: false, gc_kind: kind })
        .collect();
    let (shared, task): (Vec<PathBuf>, Vec<PathBuf>) = child_dirs(caches)
        .into_iter()
        .filter(|p| !named.iter().any(|(n, _)| p.ends_with(n)))
        .partition(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| gc::SHARED_CACHE_STORES.contains(&n)));
    rows.push(Row { key: "shared-caches", label: "Other shared caches", shown: caches.clone(), paths: shared, group: true, gc_kind: None });
    rows.push(Row { key: "task-caches", label: "Task cache folders", shown: caches.clone(), paths: task, group: true, gc_kind: Some("task-caches") });
    let worktrees: Vec<PathBuf> = child_dirs(&ws.peers_dir).iter().flat_map(|peer| child_dirs(&peer.join("tasks"))).collect();
    rows.push(Row { key: "worktrees", label: "Task worktrees", shown: ws.peers_dir.clone(), paths: worktrees, group: true, gc_kind: Some("worktrees") });
    let scratch = ws.work_dir.join("scratch");
    rows.push(Row { key: "scratch", label: "Scratch folders", shown: scratch.clone(), paths: child_dirs(&scratch), group: true, gc_kind: Some("tmp") });
    let data = ws.work_dir.join("data");
    if data.is_dir() {
        rows.push(Row { key: "work-data", label: "work/data", shown: data.clone(), paths: vec![data], group: false, gc_kind: None });
    }
    if let Some(user_cache) = home.map(|h| h.join(".cache").join("cuteafd")).filter(|p| p.is_dir()) {
        rows.push(Row { key: "user-cache", label: "~/.cache/cuteafd", shown: user_cache.clone(), paths: vec![user_cache], group: false, gc_kind: None });
    }
    let all: Vec<PathBuf> = rows.iter().flat_map(|r| r.paths.iter().cloned()).collect();
    let sizes = du_once(&all);
    let mut cats: Vec<Value> = rows.iter().map(|r| category(r, &sizes)).collect();
    cats.sort_by_key(|c| std::cmp::Reverse(c["bytes"].as_u64().unwrap_or(0)));
    let result = json!({
        "host": host, "measured_at": now_iso(), "duration_secs": started.elapsed().as_secs(),
        "disk": disk_of(&ws.state_dir), "categories": cats, "containers": containers(docker),
    });
    let dir = out.parent().context("--scan-out needs a file path")?;
    if !dir.as_os_str().is_empty() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = out.with_extension(format!("tmp-{}", std::process::id()));
    std::fs::write(&tmp, serde_json::to_vec_pretty(&result)?)?;
    std::fs::rename(&tmp, out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_ws() -> (tempfile::TempDir, Workspace, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"host214\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n\n[[remote_hosts]]\nhost = \"farbox\"\nrole = \"build\"\n",
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();
        (tmp, ws, conn)
    }

    fn add_job(conn: &Connection, name: &str, status: &str, started_at: &str) -> i64 {
        conn.execute(
            "INSERT INTO jobs (name, unit_name, workdir, command, log_path, exit_file, status, started_at, exec_mode)
             VALUES (?1, ?1 || '-' || ?3, '.', 'true', 'log', 'exit', ?2, ?3, 'local')",
            params![name, status, started_at],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    type Calls = Vec<(String, Vec<String>)>;
    fn recorder(calls: &mut Calls) -> impl FnMut(&str, Vec<String>, u64) -> Result<i64> + '_ {
        |name, cmd, _| {
            calls.push((name.to_string(), cmd));
            Ok(100 + calls.len() as i64)
        }
    }

    #[test]
    fn route_splits_host_and_page_and_refuses_odd_hosts() {
        assert_eq!(route("/api/host/raptor/gc/plan"), Some(("raptor".to_string(), "gc/plan")));
        assert_eq!(route("/api/host/a.b-c_d/storage"), Some(("a.b-c_d".to_string(), "storage")));
        for bad in ["/api/host//storage", "/api/host/raptor", "/api/host/a%20b/storage", "/api/host/$(x)/storage", "/api/hosts/raptor/storage"] {
            assert_eq!(route(bad), None, "{bad}");
        }
    }

    #[test]
    fn other_hosts_are_refused_and_never_start_a_job() {
        let (_tmp, ws, conn) = scratch_ws();
        let mut calls = Calls::new();
        for what in ["storage/refresh", "gc/plan", "gc/apply"] {
            let body = json!({ "kinds": ["tmp"], "request_id": "abcdefgh1234" });
            let (status, v) = post(&ws, &conn, "farbox", what, &body, None, &mut recorder(&mut calls));
            assert_eq!((status, v["code"].as_str()), (409, Some("host_not_local")), "{what}");
            let (status, v) = post(&ws, &conn, "nowhere", what, &body, None, &mut recorder(&mut calls));
            assert_eq!((status, v["code"].as_str()), (404, Some("unknown_host")), "{what}");
            // "local" is not a host name the page uses, and must not reach gc as an alias.
            assert_eq!(post(&ws, &conn, "local", what, &body, None, &mut recorder(&mut calls)).0, 404, "{what}");
        }
        assert!(calls.is_empty(), "{calls:?}");
        let (status, v) = get(&ws, &conn, "farbox", "storage", None);
        assert_eq!((status, v["supported"].as_bool(), v["state"].as_str()), (200, Some(false), Some("unsupported")));
        for what in ["gc/plan", "gc/apply", "gc/audit"] {
            assert_eq!(get(&ws, &conn, "farbox", what, None).0, 409, "{what}");
            assert_eq!(get(&ws, &conn, "nowhere", what, None).0, 404, "{what}");
        }
    }

    #[test]
    fn refresh_queues_one_scan_and_storage_reports_each_state() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let h = slug(&host);
        assert_eq!(get(&ws, &conn, &host, "storage", None).1["state"], "never");
        let mut calls = Calls::new();
        let (status, v) = post(&ws, &conn, &host, "storage/refresh", &json!({}), None, &mut recorder(&mut calls));
        assert_eq!((status, v["job_id"].as_i64()), (200, Some(101)));
        let (name, cmd) = calls[0].clone();
        let name = name.as_str();
        assert_eq!(name, format!("host-storage-{h}"));
        let out = storage_file(&ws, &host);
        assert!(out.starts_with(&ws.work_dir), "{out:?}");
        assert_eq!(cmd[1..], ["--root".to_string(), ws.repo_root.display().to_string(), "disk".into(), "--scan-out".into(), out.display().to_string()]);

        // A running scan is returned, not doubled.
        let id = add_job(&conn, name, "running", "2026-12-03T10:00:00Z");
        let (_, v) = post(&ws, &conn, &host, "storage/refresh", &json!({}), None, &mut recorder(&mut calls));
        assert_eq!((v["job_id"].as_i64(), v["already_running"].as_bool(), calls.len()), (Some(id), Some(true), 1));
        assert_eq!(get(&ws, &conn, &host, "storage", None).1["state"], "running");

        // Finished: the file is the answer.
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![id]).unwrap();
        scan(&ws, &out, "true", None).unwrap();
        let (_, v) = get(&ws, &conn, &host, "storage", None);
        assert_eq!((v["state"].as_str(), v["job_id"].as_i64(), v["supported"].as_bool()), (Some("ready"), Some(id), Some(true)));
        assert!(v["disk"]["total_bytes"].as_u64().unwrap() > 0);

        // A later failed scan says so and keeps the older numbers.
        add_job(&conn, name, "failed", "2099-01-01T00:00:00Z");
        let (_, v) = get(&ws, &conn, &host, "storage", None);
        assert_eq!(v["state"], "failed");
        assert!(v["categories"].is_array());
    }

    #[test]
    fn scan_sizes_each_group_and_names_its_cleanup_kind() {
        let (tmp, ws, _conn) = scratch_ws();
        let mk = |p: PathBuf, bytes: usize| {
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join("f"), vec![7u8; bytes]).unwrap();
        };
        mk(ws.caches_dir.join("kache"), 300_000);
        mk(ws.caches_dir.join("builds").join("b1"), 10);
        mk(ws.caches_dir.join("tools"), 10);
        mk(ws.caches_dir.join("codex-duel3"), 200_000);
        mk(ws.caches_dir.join("agy-ergo"), 10);
        mk(ws.peers_dir.join("agy").join("tasks").join("t1"), 10);
        std::fs::hard_link(ws.caches_dir.join("kache").join("f"), ws.peers_dir.join("agy").join("tasks").join("t1").join("linked")).unwrap();
        mk(ws.peers_dir.join("agy").join("main"), 10);
        mk(ws.work_dir.join("scratch").join("s1"), 10);
        let home = tmp.path().join("home");
        mk(home.join(".cache").join("cuteafd").join("builds"), 10);
        let docker = tmp.path().join("docker");
        std::fs::write(&docker, "#!/bin/sh\nprintf 'wip-codex\\tcuteafd-dev:cpu\\tUp 3 hours\\n'\n").unwrap();
        std::fs::set_permissions(&docker, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        let out = tmp.path().join("out").join("scan.json");
        scan(&ws, &out, &docker.display().to_string(), Some(&home)).unwrap();
        let v = read_json(&out).unwrap();
        let cat = |key: &str| v["categories"].as_array().unwrap().iter().find(|c| c["key"] == key).cloned().unwrap_or(Value::Null);
        assert_eq!(v["categories"][0]["key"], "kache", "largest first");
        assert_eq!(cat("kache")["gc_kind"], "kache");
        assert_eq!(cat("builds")["gc_kind"], "builds");
        let task = cat("task-caches");
        assert_eq!((task["entries"].as_u64(), task["gc_kind"].as_str()), (Some(2), Some("task-caches")));
        assert_eq!(task["largest"][0]["name"], "codex-duel3");
        assert!(task["bytes"].as_u64().unwrap() >= 200_000);
        assert_eq!((cat("shared-caches")["entries"].as_u64(), cat("shared-caches")["gc_kind"].is_null()), (Some(1), true));
        assert_eq!((cat("worktrees")["entries"].as_u64(), cat("worktrees")["gc_kind"].as_str()), (Some(1), Some("worktrees")), "peers/*/main is not a task worktree");
        assert!(cat("kache")["bytes"].as_u64().unwrap() >= 300_000 && cat("worktrees")["bytes"].as_u64().unwrap() < 300_000, "a file kache links into a worktree is counted once, under kache");
        assert_eq!(cat("scratch")["gc_kind"], "tmp");
        assert_eq!(cat("user-cache")["label"], "~/.cache/cuteafd");
        assert_eq!(v["containers"][0], json!({ "name": "wip-codex", "image": "cuteafd-dev:cpu", "status": "Up 3 hours" }));
        // Nothing was removed or left behind.
        assert!(ws.caches_dir.join("codex-duel3").join("f").is_file());
        assert_eq!(std::fs::read_dir(out.parent().unwrap()).unwrap().count(), 1);
        // No docker: the list is unknown, not empty.
        scan(&ws, &out, "/nonexistent/docker", None).unwrap();
        assert!(read_json(&out).unwrap()["containers"].is_null());
    }

    #[test]
    fn plan_and_apply_run_only_the_gc_command_with_checked_arguments() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let h = slug(&host);
        let mut calls = Calls::new();
        let body = json!({ "kinds": ["worktrees", "kache"], "older_than_days": 30 });
        assert_eq!(post(&ws, &conn, &host, "gc/plan", &body, Some("ui-abc"), &mut recorder(&mut calls)).0, 200);
        let plan_out = gc_file(&ws, &host, "plan").display().to_string();
        assert_eq!(calls[0].0, format!("host-gc-plan-{h}"));
        assert_eq!(calls[0].1[3..], ["gc", "--plan", "--host", &host, "--kinds", "worktrees,kache", "--older-than-days", "30", "--out", &plan_out].map(String::from));
        assert!(!calls[0].1.iter().any(|a| a == "--apply" || a == "--actor"), "a preview never removes");
        // No kinds: preview everything. Remove needs a choice.
        post(&ws, &conn, &host, "gc/plan", &json!({}), None, &mut recorder(&mut calls));
        assert!(calls[1].1.contains(&gc::KINDS.join(",")) && calls[1].1.contains(&"14".to_string()), "{:?}", calls[1]);

        for (bad, why) in [
            (json!({ "kinds": [], "request_id": "abcdefgh1234" }), "no kinds"),
            (json!({ "kinds": ["tmp"] }), "no request id"),
            (json!({ "kinds": ["tmp"], "request_id": "abc; rm -rf" }), "bad request id"),
            (json!({ "kinds": ["tmp", "everything"], "request_id": "abcdefgh1234" }), "unknown kind"),
            (json!({ "kinds": "tmp", "request_id": "abcdefgh1234" }), "kinds not a list"),
            (json!({ "kinds": ["tmp"], "older_than_days": 0, "request_id": "abcdefgh1234" }), "zero days"),
            (json!({ "kinds": ["tmp"], "older_than_days": "7; x", "request_id": "abcdefgh1234" }), "days not a number"),
        ] {
            assert_eq!(post(&ws, &conn, &host, "gc/apply", &bad, None, &mut recorder(&mut calls)).0, 400, "{why}");
        }
        assert_eq!(calls.len(), 2);

        // No preview, a preview for other choices, a changed or an old preview: nothing is removed.
        let plan_path = gc_file(&ws, &host, "plan");
        std::fs::create_dir_all(plan_path.parent().unwrap()).unwrap();
        let save_plan = |kinds: &[&str], days: u64, made: &str| {
            let cats: serde_json::Map<String, Value> = kinds.iter().map(|k| (k.to_string(), json!([]))).collect();
            std::fs::write(&plan_path, json!({ "host": host, "generated_at": made, "older_than_days": days, "duration_ms": 1, "categories": cats }).to_string()).unwrap();
        };
        let ago = |secs: i64| (chrono::Utc::now() - chrono::Duration::seconds(secs)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let made = ago(60);
        let body = json!({ "kinds": ["tmp", "builds"], "older_than_days": 7, "request_id": "abcdefgh1234", "previewed_at": made });
        let code = |calls: &mut Calls, body: &Value| { let (st, v) = post(&ws, &conn, &host, "gc/apply", body, None, &mut recorder(calls)); (st, v["code"].as_str().unwrap_or("").to_string()) };
        let _ = std::fs::remove_file(&plan_path);
        assert_eq!(code(&mut calls, &body), (409, "preview_missing".into()));
        for (kinds, days) in [(vec!["tmp"], 7), (vec!["tmp", "builds", "kache"], 7), (vec!["builds", "tmp"], 14)] {
            save_plan(&kinds, days, &made);
            assert_eq!(code(&mut calls, &body), (409, "preview_mismatch".into()), "{kinds:?} {days}");
        }
        save_plan(&["builds", "tmp"], 7, &ago(30));
        assert_eq!(code(&mut calls, &body), (409, "preview_changed".into()), "a newer preview than the page showed");
        let mut no_time = body.clone();
        no_time.as_object_mut().unwrap().remove("previewed_at");
        assert_eq!(code(&mut calls, &no_time), (409, "preview_changed".into()));
        let old = ago(PREVIEW_MAX_AGE_SECS + 120);
        save_plan(&["builds", "tmp"], 7, &old);
        let mut stale = body.clone();
        stale["previewed_at"] = old.clone().into();
        assert_eq!(code(&mut calls, &stale), (409, "preview_stale".into()));
        save_plan(&["builds", "tmp"], 7, &made);
        let planning = add_job(&conn, &format!("host-gc-plan-{h}"), "running", "2026-12-03T10:00:00Z");
        assert_eq!(code(&mut calls, &body), (409, "preview_running".into()));
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![planning]).unwrap();
        assert_eq!(calls.len(), 2, "{calls:?}");

        // The matching, fresh preview: the job removes only from its own copy of that preview.
        let (status, v) = post(&ws, &conn, &host, "gc/apply", &body, Some("ui-0123abcd"), &mut recorder(&mut calls));
        assert_eq!((status, v["job_id"].as_i64()), (200, Some(103)), "{v}");
        let (name, cmd) = calls[2].clone();
        assert_eq!(name, format!("host-gc-apply-{h}-abcdefgh1234"));
        let out = gc_file(&ws, &host, "apply-abcdefgh1234").display().to_string();
        let frozen = gc_file(&ws, &host, "apply-abcdefgh1234.plan");
        assert_eq!(cmd[3..], ["gc", "--apply", "--from-plan", &frozen.display().to_string(), "--host", &host, "--kinds", "builds,tmp", "--older-than-days", "7", "--actor", "operator-ui", "--out", &out, "--session", "ui-0123abcd"].map(String::from));
        assert!(!cmd.iter().any(|a| a == "--force"));
        save_plan(&["kache"], 30, &ago(1));
        assert_eq!(read_json(&frozen).unwrap()["generated_at"], made.as_str(), "a later preview does not change what this cleanup may remove");

        // The same press again is the same job; another press while it runs is refused.
        let id = add_job(&conn, &name, "running", "2026-12-03T10:00:00Z");
        let (_, v) = post(&ws, &conn, &host, "gc/apply", &body, None, &mut recorder(&mut calls));
        assert_eq!((v["job_id"].as_i64(), v["already_received"].as_bool()), (Some(id), Some(true)));
        let other = json!({ "kinds": ["tmp"], "request_id": "zzzzzzzz9999" });
        assert_eq!(post(&ws, &conn, &host, "gc/apply", &other, None, &mut recorder(&mut calls)).1["code"], "busy");
        assert_eq!(calls.len(), 3);
        let (_, v) = get(&ws, &conn, &host, "gc/apply", None);
        assert_eq!((v["state"].as_str(), v["request_id"].as_str()), (Some("running"), Some("abcdefgh1234")));

        // Done: the job's own result file is returned.
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![id]).unwrap();
        assert_eq!(get(&ws, &conn, &host, "gc/apply", None).1["state"], "failed", "no result file is not a success");
        std::fs::create_dir_all(Path::new(&out).parent().unwrap()).unwrap();
        std::fs::write(&out, r#"{"removed":[{"kind":"tmp","path":"/x","bytes":5}],"skipped":[],"failed":[]}"#).unwrap();
        let (_, v) = get(&ws, &conn, &host, "gc/apply", None);
        assert_eq!((v["state"].as_str(), v["result"]["removed"][0]["bytes"].as_u64()), (Some("ready"), Some(5)));
    }

    #[test]
    fn plan_and_audit_read_what_gc_wrote() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let (_, v) = get(&ws, &conn, &host, "gc/plan", None);
        assert_eq!((v["state"].as_str(), v["plan"].is_null(), v["kinds"].as_array().map(|k| k.len())), (Some("never"), true, Some(gc::KINDS.len())));
        let plan = gc::plan(&ws, &conn, &host, &gc::KINDS, 7, &gc::Probes { systemctl: "true".into(), docker: "true".into(), gh: "true".into() }).unwrap();
        let file = gc_file(&ws, &host, "plan");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, serde_json::to_vec(&plan).unwrap()).unwrap();
        let (_, v) = get(&ws, &conn, &host, "gc/plan", None);
        assert_eq!((v["state"].as_str(), v["plan"]["older_than_days"].as_u64()), (Some("ready"), Some(7)));

        for (n, h) in [(1, host.as_str()), (2, "farbox"), (3, host.as_str())] {
            conn.execute(
                "INSERT INTO events (kind, actor, summary, details_json, created_at) VALUES ('gc.remove', 'operator-ui', 'x', ?1, ?2)",
                params![json!({ "host": h, "path": format!("/p{n}"), "bytes": n, "actor": "operator-ui" }).to_string(), now_iso()],
            )
            .unwrap();
        }
        let (status, v) = get(&ws, &conn, &host, "gc/audit", Some(1));
        assert_eq!((status, v["rows"].as_array().map(|r| r.len()), v["rows"][0]["path"].as_str()), (200, Some(1), Some("/p3")));
        assert_eq!(get(&ws, &conn, &host, "gc/audit", None).1["rows"].as_array().unwrap().len(), 2, "this host's rows only");
        assert_eq!(get(&ws, &conn, &host, "nothing", None).0, 404);
    }
    #[test]
    fn two_presses_at_once_start_one_job() {
        let (_tmp, ws, conn) = scratch_ws();
        drop(conn);
        let host = gc::check_host(&ws, None).unwrap();
        let launches = std::sync::atomic::AtomicUsize::new(0);
        let gate = std::sync::Barrier::new(2);
        let press = |conn: Connection, what: &'static str, body: Value| {
            gate.wait();
            // Like the real launcher: slow, and the job is in the table only when it returns.
            let mut launch = |name: &str, _cmd: Vec<String>, _max: u64| -> Result<i64> {
                launches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(150));
                Ok(add_job(&conn, name, "running", &now_iso()))
            };
            post(&ws, &conn, &host, what, &body, None, &mut launch)
        };
        for (what, body) in [("storage/refresh", json!({})), ("gc/plan", json!({ "kinds": ["tmp"] }))] {
            launches.store(0, std::sync::atomic::Ordering::SeqCst);
            let (c1, c2) = (crate::db::open_workspace_db(&ws).unwrap(), crate::db::open_workspace_db(&ws).unwrap());
            let (b1, b2) = (body.clone(), body.clone());
            let (a, b) = std::thread::scope(|s| {
                let (x, y) = (s.spawn(|| press(c1, what, b1)), s.spawn(|| press(c2, what, b2)));
                (x.join().unwrap(), y.join().unwrap())
            });
            assert_eq!(launches.load(std::sync::atomic::Ordering::SeqCst), 1, "{what}: {a:?} {b:?}");
            let jobs: i64 = crate::db::open_workspace_db(&ws).unwrap().query_row("SELECT COUNT(*) FROM jobs WHERE status = 'running'", [], |r| r.get(0)).unwrap();
            assert_eq!(jobs, 1, "{what}");
            crate::db::open_workspace_db(&ws).unwrap().execute("UPDATE jobs SET status = 'succeeded'", []).unwrap();
            // One started it; the other was told about that job, or that one is running.
            let ids: Vec<Option<i64>> = [&a, &b].iter().map(|r| r.1["job_id"].as_i64()).collect();
            assert!(ids[0] == ids[1] || [&a, &b].iter().any(|r| r.1["code"] == "busy"), "{a:?} {b:?}");
        }
    }

}
