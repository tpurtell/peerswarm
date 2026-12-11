//! Host Detail (#214): folder sizes and cleanup for the dashboard's host page.
//!
//! Anything slow (sizing folders, the cleanup preview, the cleanup itself) runs as a durable job
//! that writes one JSON file under `work/data`. The endpoints only queue those jobs and read the
//! files, so no request waits and there is no schema change. Every configured host has these pages
//! (#585): this host's own sizes come from `disk --scan-out`, another host's from one SSH scan, and
//! cleanup on any host goes through `host_gc` (one press of Clean up is one job that previews and then
//! removes only what that preview listed).

use crate::config::Workspace;
use crate::gc;
use crate::host_gc;
use crate::models::now_iso;
use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;

pub use crate::host_gc::{InUse, Launch};

/// The real launcher: a local `peerswarm job` with no lock, so it pauses nothing.
pub fn launch_job(ws: &Workspace, conn: &Connection, name: &str, command: Vec<String>, max_run: u64) -> Result<i64> {
    let args = crate::jobs::RunJobArgs {
        name: name.to_string(), peer_id: None, host: None, lane: None, colab: None, item_id: None,
        workdir: Some(ws.repo_root.clone()), locks: Vec::new(), exclusive: false, wait: None, max_run: Some(max_run),
        brief_path: None, notify_master: false, sync: false, sync_slug: None, retried_from_job_id: None, command,
    };
    Ok(crate::jobs::run_job(ws, conn, args)?.id)
}

type Reply = (u16, Value);

/// Each of these jobs is stopped after 30 minutes (`--max-run`), so a stuck one cannot block the next.
const MAX_RUN_SECS: u64 = 1800;

fn err(status: u16, code: &str, msg: &str) -> Reply {
    (status, json!({ "error": msg, "code": code }))
}

/// Job names and file names take the host name with only `[A-Za-z0-9_-]` (what a job name keeps).
pub(crate) fn slug(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' }).collect()
}

/// `Ok((name, is this host))` for a configured host, `Err(404)` for anything else.
fn known_host(ws: &Workspace, host: &str) -> std::result::Result<(String, bool), Reply> {
    match host_gc::resolve_host(ws, host) {
        Some(h) => {
            let local = h == host_gc::local_host(ws);
            Ok((h, local))
        }
        None => Err(err(404, "unknown_host", "No such host.")),
    }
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
    active: bool,
    failed: bool,
    started_at: String,
}

/// The newest job whose name is `name`, for display (a read error shows as none).
fn last_job(conn: &Connection, name: &str) -> Option<Job> {
    last_job_checked(conn, name).ok().flatten()
}

/// The newest job whose name is `name`: `Ok(None)` only when the jobs table says there is none.
fn last_job_checked(conn: &Connection, name: &str) -> Result<Option<Job>> {
    conn.query_row(
        "SELECT id, status, started_at FROM jobs WHERE name = ?1 ORDER BY id DESC LIMIT 1",
        params![name],
        |r| {
            let status: String = r.get(1)?;
            Ok(Job {
                id: r.get(0)?,
                active: !matches!(status.as_str(), "succeeded" | "failed" | "stopped"),
                failed: status != "succeeded",
                started_at: r.get(2)?,
            })
        },
    )
    .optional()
    .context("the jobs table could not be read")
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
    let (host, local) = match known_host(ws, host) {
        Ok(x) => x,
        Err(reply) => return reply,
    };
    let h = slug(&host);
    match what {
        "storage" => {
            let job = last_job(conn, &format!("host-storage-{h}"));
            let file = read_json(&storage_file(ws, &host));
            let state = job_state(job.as_ref(), file.as_ref(), "measured_at");
            if !local {
                return (200, host_gc::storage_view(ws, conn, &host, file, state, job.map(|j| j.id)));
            }
            let mut v = file.unwrap_or_else(|| json!({}));
            v["host"] = host.into();
            v["supported"] = true.into();
            v["state"] = state.into();
            v["job_id"] = job.map(|j| j.id).into();
            (200, v)
        }
        "gc/plan" => {
            let job = last_job(conn, &format!("host-gc-plan-{h}"));
            let file = read_json(&gc_file(ws, &host, "plan"));
            let state = job_state(job.as_ref(), file.as_ref(), "generated_at");
            // This host's own preview is gc's plan (every path); an engine preview is a bounded summary.
            let (plan, summary) = match file {
                Some(f) if f.get("categories").is_some() => (f, Value::Null),
                Some(f) => (Value::Null, f),
                None => (Value::Null, Value::Null),
            };
            let kinds = host_gc::host_kinds(ws, &host);
            let in_use = host_gc::live_in_use(ws, &[]).map(|m| host_gc::use_of(&m, &host).in_use).unwrap_or(true);
            (200, json!({ "host": host, "state": state, "job_id": job.map(|j| j.id), "plan": plan, "summary": summary,
                          "kinds": kinds.kinds, "kinds_probed": kinds.probed, "in_use": in_use }))
        }
        "gc/apply" => host_gc::get_apply(ws, conn, &host),
        "gc/audit" => host_gc::get_audit(ws, conn, &host, limit.unwrap_or(20).clamp(1, 100)),
        _ => err(404, "not_found", "No such host page."),
    }
}

/// `POST /api/host/<host>/<what>`: storage/refresh | gc/plan | gc/run. The caller is already a
/// signed-in operator. `session` is an opaque id for the audit row, never a token.
pub fn post(ws: &Workspace, conn: &Connection, host: &str, what: &str, body: &Value, session: Option<&str>, launch: Launch, in_use: InUse) -> Reply {
    let (host, local) = match known_host(ws, host) {
        Ok(x) => x,
        Err(reply) => return reply,
    };
    let h = slug(&host);
    let base = |sub: &[&str]| -> Result<Vec<String>> {
        Ok([crate::jobs::resolve_peerswarm_exe()?, "--root".into(), ws.repo_root.display().to_string()].into_iter().chain(sub.iter().map(|s| s.to_string())).collect())
    };
    let queued = |r: Result<i64>| match r {
        Ok(id) => (200, json!({ "job_id": id })),
        Err(e) => err(500, "launch_failed", &format!("The job could not be started: {e:#}")),
    };
    match what {
        "storage/refresh" => {
            let _one_at_a_time = host_gc::START.lock().unwrap_or_else(|e| e.into_inner());
            let name = format!("host-storage-{h}");
            match last_job_checked(conn, &name) {
                Ok(Some(j)) if j.active => return (200, json!({ "job_id": j.id, "already_running": true })),
                Ok(_) => {}
                Err(e) => return err(503, "state_unknown", &format!("Whether {host} is being measured could not be read, so nothing was started: {e:#}")),
            }
            let out = storage_file(ws, &host).display().to_string();
            if local {
                return queued(base(&["disk", "--scan-out", &out]).and_then(|cmd| launch(&name, cmd, MAX_RUN_SECS)));
            }
            // Another host: not while it is in use (zero SSH); the cached numbers stay.
            match in_use(&[]) {
                Ok(m) => {
                    let u = host_gc::use_of(&m, &host);
                    if u.in_use {
                        return (409, json!({ "error": format!("{host} is in use, so it was not measured."), "code": "host_in_use", "reason": u.reason, "holder": u.holder }));
                    }
                }
                Err(e) => return err(503, "in_use_unknown", &format!("Which hosts are in use could not be read, so nothing was started: {e:#}")),
            }
            queued(base(&["disk", "--scan-out", &out, "--host", &host]).and_then(|cmd| launch(&name, cmd, MAX_RUN_SECS)))
        }
        "gc/plan" => {
            let _one_at_a_time = host_gc::START.lock().unwrap_or_else(|e| e.into_inner());
            match last_job_checked(conn, &format!("host-gc-plan-{h}")) {
                Ok(j) => host_gc::post_plan(ws, &host, body, launch, in_use, j.is_some_and(|j| j.active)),
                Err(e) => err(503, "state_unknown", &format!("Whether a preview of {host} is running could not be read, so nothing was started: {e:#}")),
            }
        }
        "gc/run" => host_gc::post_run(ws, conn, &host, body, session, launch, in_use),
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

    /// Every configured host free (the in-use source's answer when nothing is leased).
    fn free(ws: &Workspace) -> impl FnMut(&[i64]) -> Result<host_gc::InUseMap> + '_ {
        move |_| Ok(host_gc::fleet_hosts(ws).into_iter().map(|h| (h, host_gc::HostUse::default())).collect())
    }
    fn used<'a>(ws: &'a Workspace, host: &'a str) -> impl FnMut(&[i64]) -> Result<host_gc::InUseMap> + 'a {
        move |_| Ok(host_gc::fleet_hosts(ws).into_iter().map(|h| {
            let u = if h == host { host_gc::HostUse { in_use: true, reason: Some("exclusive_held".into()), holder: Some("codex job #7".into()), group: None } } else { host_gc::HostUse::default() };
            (h, u)
        }).collect())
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
    fn every_configured_host_is_known_and_others_are_refused() {
        let (_tmp, ws, conn) = scratch_ws();
        let mut calls = Calls::new();
        for what in ["storage/refresh", "gc/plan", "gc/run"] {
            let body = json!({ "kinds": ["tmp"], "request_id": "abcdefgh1234" });
            let (status, v) = post(&ws, &conn, "nowhere", what, &body, None, &mut recorder(&mut calls), &mut free(&ws));
            assert_eq!((status, v["code"].as_str()), (404, Some("unknown_host")), "{what}");
            // "local" is not a host name the page uses, and must not reach gc as an alias.
            assert_eq!(post(&ws, &conn, "local", what, &body, None, &mut recorder(&mut calls), &mut free(&ws)).0, 404, "{what}");
        }
        assert!(calls.is_empty(), "{calls:?}");
        // Another configured host has every page now (#585).
        let (status, v) = get(&ws, &conn, "farbox", "storage", None);
        assert_eq!((status, v["supported"].as_bool(), v["state"].as_str(), v["stale"].as_bool()), (200, Some(true), Some("never"), Some(false)));
        for what in ["gc/plan", "gc/apply", "gc/audit"] {
            assert_eq!(get(&ws, &conn, "farbox", what, None).0, 200, "{what}");
            assert_eq!(get(&ws, &conn, "nowhere", what, None).0, 404, "{what}");
        }
        // With no engine configured, another host lists nothing to clean up.
        let (_, v) = get(&ws, &conn, "farbox", "gc/plan", None);
        assert_eq!((v["kinds"].clone(), v["kinds_probed"].as_bool()), (json!([]), Some(true)));
        for what in ["gc/run", "gc/plan"] {
            let (status, v) = post(&ws, &conn, "farbox", what, &json!({ "kinds": ["scraps"], "request_id": "abcdefgh1234" }), None, &mut recorder(&mut calls), &mut free(&ws));
            assert_eq!((status, v["code"].as_str()), (503, Some("fleet_unavailable")), "{what}: another host's kinds all need the engine");
        }
        // Another host is measured by its own job over SSH, and never while it is in use (nothing is started).
        let (status, v) = post(&ws, &conn, "farbox", "storage/refresh", &json!({}), None, &mut recorder(&mut calls), &mut used(&ws, "farbox"));
        assert_eq!((status, v["code"].as_str(), v["reason"].as_str(), calls.len()), (409, Some("host_in_use"), Some("exclusive_held"), 0));
        let (status, _) = post(&ws, &conn, "farbox", "storage/refresh", &json!({}), None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((status, calls[0].0.as_str()), (200, "host-storage-farbox"));
        assert_eq!(calls[0].1[3..], ["disk", "--scan-out", &storage_file(&ws, "farbox").display().to_string(), "--host", "farbox"].map(String::from));
    }

    #[test]
    fn refresh_queues_one_scan_and_storage_reports_each_state() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let h = slug(&host);
        assert_eq!(get(&ws, &conn, &host, "storage", None).1["state"], "never");
        let mut calls = Calls::new();
        let (status, v) = post(&ws, &conn, &host, "storage/refresh", &json!({}), None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((status, v["job_id"].as_i64()), (200, Some(101)));
        let (name, cmd) = calls[0].clone();
        let name = name.as_str();
        assert_eq!(name, format!("host-storage-{h}"));
        let out = storage_file(&ws, &host);
        assert!(out.starts_with(&ws.work_dir), "{out:?}");
        assert_eq!(cmd[1..], ["--root".to_string(), ws.repo_root.display().to_string(), "disk".into(), "--scan-out".into(), out.display().to_string()]);

        // A running scan is returned, not doubled.
        let id = add_job(&conn, name, "running", "2026-12-03T10:00:00Z");
        let (_, v) = post(&ws, &conn, &host, "storage/refresh", &json!({}), None, &mut recorder(&mut calls), &mut free(&ws));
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
    fn a_jobs_table_that_cannot_be_read_starts_no_preview_and_no_scan() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let mut calls = Calls::new();
        conn.execute_batch("ALTER TABLE jobs RENAME TO jobs_away").unwrap();
        for what in ["gc/plan", "storage/refresh"] {
            let (s, v) = post(&ws, &conn, &host, what, &json!({ "kinds": ["tmp"], "older_than_hours": 3 }), None, &mut recorder(&mut calls), &mut free(&ws));
            assert_eq!((s, v["code"].as_str()), (503, Some("state_unknown")), "{what}: {v}");
        }
        assert!(calls.is_empty(), "nothing was launched: {calls:?}");
        conn.execute_batch("ALTER TABLE jobs_away RENAME TO jobs").unwrap();
    }

    #[test]
    fn plan_and_run_start_only_the_gc_command_with_checked_arguments() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let h = slug(&host);
        let mut calls = Calls::new();
        let body = json!({ "kinds": ["worktrees", "kache"], "older_than_hours": 3 });
        assert_eq!(post(&ws, &conn, &host, "gc/plan", &body, Some("ui-abc"), &mut recorder(&mut calls), &mut free(&ws)).0, 200, "a preview never needs the confirm");
        let plan_out = gc_file(&ws, &host, "plan").display().to_string();
        assert_eq!(calls[0].0, format!("host-gc-plan-{h}"));
        assert_eq!(calls[0].1[3..], ["gc", "--plan", "--host", &host, "--kinds", "worktrees,kache", "--older-than-hours", "3", "--actor", "operator-ui", "--out", &plan_out].map(String::from));
        assert!(!calls[0].1.iter().any(|a| a == "--apply"), "a preview never removes");
        // No kinds: preview everything this host lists; no age: 12 hours. Remove needs a choice.
        post(&ws, &conn, &host, "gc/plan", &json!({}), None, &mut recorder(&mut calls), &mut free(&ws));
        assert!(calls[1].1.contains(&"builds,worktrees,task-caches,tmp,kache".to_string()) && calls[1].1.ends_with(&["--older-than-hours".into(), "12".into(), "--actor".into(), "operator-ui".into(), "--out".into(), plan_out.clone()]), "{:?}", calls[1]);

        for (bad, why) in [
            (json!({ "kinds": [], "request_id": "abcdefgh1234" }), "no kinds"),
            (json!({ "kinds": ["tmp"] }), "no request id"),
            (json!({ "kinds": ["tmp"], "request_id": "short" }), "short request id"),
            (json!({ "kinds": ["tmp"], "request_id": "abc; rm -rf" }), "bad request id"),
            (json!({ "kinds": ["tmp", "everything"], "request_id": "abcdefgh1234" }), "unknown kind"),
            (json!({ "kinds": "tmp", "request_id": "abcdefgh1234" }), "kinds not a list"),
            (json!({ "kinds": ["tmp"], "older_than_hours": 0, "request_id": "abcdefgh1234" }), "zero hours"),
            (json!({ "kinds": ["tmp"], "older_than_hours": 2, "request_id": "abcdefgh1234" }), "under the 3-hour floor"),
            (json!({ "kinds": ["tmp"], "older_than_hours": gc::MAX_AGE_HOURS + 1, "request_id": "abcdefgh1234" }), "over 10 years"),
            (json!({ "kinds": ["tmp"], "older_than_hours": u64::MAX, "request_id": "abcdefgh1234" }), "u64::MAX"),
            (json!({ "kinds": ["tmp"], "older_than_hours": "12; x", "request_id": "abcdefgh1234" }), "hours not a number"),
            (json!({ "kinds": ["tmp"], "older_than_hours": 2.5, "request_id": "abcdefgh1234" }), "hours not whole"),
            (json!({ "kinds": ["tmp"], "older_than_days": 3, "request_id": "abcdefgh1234" }), "days from an old page"),
            (json!({ "kinds": ["tmp", "kache"], "request_id": "abcdefgh1234" }), "kache without the confirm (TJ #207)"),
            (json!({ "kinds": ["kache"], "request_id": "abcdefgh1234", "confirm": "yes" }), "kache with a wrong confirm"),
        ] {
            assert_eq!(post(&ws, &conn, &host, "gc/run", &bad, None, &mut recorder(&mut calls), &mut free(&ws)).0, 400, "{why}");
            if bad.get("older_than_hours").is_some() || bad.get("older_than_days").is_some() {
                assert_eq!(post(&ws, &conn, &host, "gc/plan", &bad, None, &mut recorder(&mut calls), &mut free(&ws)).0, 400, "preview: {why}");
            }
        }
        assert_eq!(post(&ws, &conn, &host, "gc/run", &json!({ "kinds": ["kache"], "request_id": "abcdefgh1234" }), None, &mut recorder(&mut calls), &mut free(&ws)).1["code"], "confirm_required");
        // An engine kind with no engine configured: the fleet is not set up, said as such.
        let (status, v) = post(&ws, &conn, &host, "gc/run", &json!({ "kinds": ["tmp", "scraps"], "request_id": "abcdefgh1234" }), None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((status, v["code"].as_str()), (503, Some("fleet_unavailable")));
        assert_eq!(calls.len(), 2);
        // The old two-step removal from a shown preview is gone: no request removes without being gc/run.
        let (status, v) = post(&ws, &conn, &host, "gc/apply", &json!({ "kinds": ["tmp"], "request_id": "abcdefgh1234" }), None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((status, v["code"].as_str(), calls.len()), (404, Some("not_found"), 2));
        // In use: nothing starts, preview or cleanup.
        for what in ["gc/plan", "gc/run"] {
            let (status, v) = post(&ws, &conn, &host, what, &json!({ "kinds": ["tmp"], "request_id": "abcdefgh1234" }), None, &mut recorder(&mut calls), &mut used(&ws, &host));
            assert_eq!((status, v["code"].as_str(), calls.len()), (409, Some("host_in_use"), 2), "{what}");
        }

        // One press is one job: the cleanup wrapper, which previews and removes from that same preview.
        let planning = add_job(&conn, &format!("host-gc-plan-{h}"), "running", "2026-12-03T10:00:00Z");
        let body = json!({ "kinds": ["tmp", "builds"], "older_than_hours": 12, "request_id": "abcdefgh1234" });
        let mut jobs = |name: &str, cmd: Vec<String>, max: u64| -> Result<i64> {
            let m = host_gc::read_meta(&ws, &host, "abcdefgh1234").unwrap().expect("the meta is written before the job");
            assert_eq!((m.state.as_str(), m.job_id), ("launching", None));
            calls.push((format!("{name} {max}"), cmd));
            Ok(add_job(&conn, name, "running", "2026-12-03T10:00:00Z"))
        };
        let (status, v) = post(&ws, &conn, &host, "gc/run", &body, Some("ui-0123abcd"), &mut jobs, &mut free(&ws));
        let id = v["job_id"].as_i64().unwrap();
        assert_eq!((status, v["already_received"].as_bool()), (200, Some(false)), "{v}");
        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?1", params![planning]).unwrap();
        let (name, cmd) = calls[2].clone();
        let name_only = format!("host-gc-apply-{h}-abcdefgh1234");
        assert_eq!(name, format!("{name_only} 1800"), "one native step: 1,500 s + 300 s");
        assert_eq!(cmd[1..3], ["--root".to_string(), ws.repo_root.display().to_string()]);
        assert_eq!(cmd[3..], ["gc", "--apply", "--host", &host, "--kinds", "builds,tmp", "--older-than-hours", "12", "--request", "abcdefgh1234", "--actor", "operator-ui", "--session", "ui-0123abcd"].map(String::from));
        assert!(!cmd[3..].iter().any(|a| a == "--force" || a == "--from-plan" || a.contains("cache")), "no build-cache kind without the confirm: {cmd:?}");
        let m = host_gc::read_meta(&ws, &host, "abcdefgh1234").unwrap().unwrap();
        assert_eq!((m.state.as_str(), m.job_id, m.scopes.clone()), ("launched", Some(id), vec!["scraps".to_string()]));

        // The same press again is the same job; the same id with other choices is refused; another press while it runs is busy.
        let (_, v) = post(&ws, &conn, &host, "gc/run", &body, None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((v["job_id"].as_i64(), v["already_received"].as_bool()), (Some(id), Some(true)));
        let changed = json!({ "kinds": ["tmp"], "older_than_hours": 12, "request_id": "abcdefgh1234" });
        assert_eq!(post(&ws, &conn, &host, "gc/run", &changed, None, &mut recorder(&mut calls), &mut free(&ws)).1["code"], "request_id_conflict");
        let other = json!({ "kinds": ["tmp"], "request_id": "zzzzzzzz9999" });
        let (status, v) = post(&ws, &conn, &host, "gc/run", &other, None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((status, v["code"].as_str(), v["job_id"].as_i64()), (409, Some("busy"), Some(id)));
        assert_eq!(calls.len(), 3);
        let (_, v) = get(&ws, &conn, &host, "gc/apply", None);
        assert_eq!((v["state"].as_str(), v["request_id"].as_str(), v["job_id"].as_i64()), (Some("queued"), Some("abcdefgh1234"), Some(id)), "not started yet: {v}");
        assert_eq!((v["kinds"].clone(), v["older_than_hours"].as_u64()), (json!(["builds", "tmp"]), Some(12)));

        // A new press once it is done is a new cleanup.
        conn.execute("UPDATE jobs SET status = 'failed' WHERE id = ?1", params![id]).unwrap();
        assert_eq!(get(&ws, &conn, &host, "gc/apply", None).1["state"], "failed", "a job that ended without starting this host is not a success");
        let (status, _) = post(&ws, &conn, &host, "gc/run", &other, None, &mut recorder(&mut calls), &mut free(&ws));
        assert_eq!((status, calls.len(), calls[3].0.clone()), (200, 4, format!("host-gc-apply-{h}-zzzzzzzz9999")));
    }

    #[test]
    fn plan_and_audit_read_what_gc_wrote() {
        let (_tmp, ws, conn) = scratch_ws();
        let host = gc::check_host(&ws, None).unwrap();
        let (_, v) = get(&ws, &conn, &host, "gc/plan", None);
        assert_eq!((v["state"].as_str(), v["plan"].is_null(), v["kinds"].as_array().map(|k| k.len())), (Some("never"), true, Some(gc::KINDS.len())));
        let plan = gc::plan(&ws, &conn, &host, &gc::KINDS, 12, &gc::Probes { systemctl: "true".into(), docker: "true".into(), gh: "true".into() }).unwrap();
        let file = gc_file(&ws, &host, "plan");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, serde_json::to_vec(&plan).unwrap()).unwrap();
        let (_, v) = get(&ws, &conn, &host, "gc/plan", None);
        assert_eq!((v["state"].as_str(), v["plan"]["older_than_hours"].as_u64()), (Some("ready"), Some(12)));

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
            post(&ws, &conn, &host, what, &body, None, &mut launch, &mut free(&ws))
        };
        for (what, body) in [
            ("storage/refresh", json!({})),
            ("gc/plan", json!({ "kinds": ["tmp"] })),
            ("gc/run", json!({ "kinds": ["tmp"], "request_id": "samepress0001" })),
        ] {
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
