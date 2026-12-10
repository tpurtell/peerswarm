//! Best-effort cleanup of canonical job-owned ephemeral containers (PR1).
//! No resource fence or release semantics are changed here. Observing absent
//! containers cannot prove an unsettled Docker launch will never complete.
use crate::config::Workspace;
use crate::{db, jobs, tmux::shell_quote};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::process::{Command, Output};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const SCRIPT: &str = include_str!("ephemeral_cleanup.sh");
const HOOK_TIMEOUT: &str = "23s"; // +2s timeout kill grace: <=25s total.
const SWEEP_INTERVAL: Duration = Duration::from_secs(15);

pub(crate) fn generation(unit: &str) -> Option<&str> {
    let name = unit.strip_suffix(".service").unwrap_or(unit);
    let (prefix, gen) = name.rsplit_once("-r1-")?;
    (!prefix.is_empty()
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        && gen.len() == 32
        && gen
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(gen)
}

pub(crate) fn workspace_id(ws: &Workspace) -> String {
    let canonical = ws
        .state_dir
        .canonicalize()
        .unwrap_or_else(|_| ws.state_dir.clone());
    format!(
        "{:x}",
        Sha256::digest(canonical.as_os_str().as_encoded_bytes())
    )
}

/// systemd's command line parser is not a shell parser. Quote literal argv,
/// double specifier `%`, and use the `:` executable prefix to suppress variable
/// substitution. The entire fixed script remains one argv string for bash.
fn unit_quote(value: &str) -> String {
    let text = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
        .replace('%', "%%");
    format!("\"{text}\"")
}

pub(crate) fn stop_post_property(
    ws: &Workspace,
    job_id: i64,
    unit: &str,
    receipt: &str,
) -> Option<String> {
    if crate::config::is_test_env_isolation_active() || crate::tmux::is_test_tmux_isolation_active()
    {
        return None;
    }
    stop_post_argv(&workspace_id(ws), job_id, unit, receipt)
}

fn stop_post_argv(workspace: &str, job_id: i64, unit: &str, receipt: &str) -> Option<String> {
    let gen = generation(unit)?;
    let fields = [
        workspace.to_string(),
        job_id.to_string(),
        unit.to_string(),
        gen.to_string(),
        receipt.to_string(),
    ];
    let args = fields
        .iter()
        .map(|v| unit_quote(v))
        .collect::<Vec<_>>()
        .join(" ");
    Some(format!("--property=ExecStopPost=-:/usr/bin/env timeout --kill-after=2s {HOOK_TIMEOUT} bash -c {} peerswarm-ephemeral cleanup {args}", unit_quote(SCRIPT)))
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd)]
struct Identity {
    id: i64,
    unit: String,
    generation: String,
}

fn parse_inventory(raw: &str) -> Option<BTreeSet<Identity>> {
    raw.lines()
        .map(|line| {
            let mut fields = line.split('|');
            let id: i64 = fields.next()?.parse().ok()?;
            let unit = fields.next()?;
            let gen = fields.next()?;
            if id <= 0
                || generation(unit)? != gen
                || !unit.ends_with(".service")
                || fields.next().is_some()
            {
                return None;
            }
            Some(Identity {
                id,
                unit: unit.to_string(),
                generation: gen.to_string(),
            })
        })
        .collect()
}

/// Run one bounded cleanup/list operation, *only* from the async sweep worker.
/// Remote shell uses the exact same fixed script and literal argv; no remote
/// PeerSwarm binary is required. Host is drawn from the configured worker set.
fn scan_command(
    host: &str,
    mode: &str,
    workspace: &str,
    identity: Option<&Identity>,
) -> std::io::Result<Output> {
    let limit = if mode == "list" { "7s" } else { HOOK_TIMEOUT };
    let mut args = vec![
        "timeout".to_string(),
        "--kill-after=2s".into(),
        limit.into(),
        "bash".into(),
        "-c".into(),
        SCRIPT.into(),
        "peerswarm-ephemeral".into(),
        mode.into(),
        workspace.into(),
    ];
    if let Some(i) = identity {
        args.extend([i.id.to_string(), i.unit.clone(), i.generation.clone()]);
    }
    if host == "local" {
        Command::new(&args[0]).args(&args[1..]).output()
    } else {
        let remote = args
            .iter()
            .map(|arg| shell_quote(arg))
            .collect::<Vec<_>>()
            .join(" ");
        // Local ssh bound includes connection setup and remote script time.
        Command::new("timeout")
            .args([
                "--kill-after=2s",
                "33s",
                "ssh",
                "-n",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "--",
                host,
                &remote,
            ])
            .output()
    }
}

#[derive(Default)]
struct Sweep {
    active: bool,
    last: Option<Instant>,
    host_index: usize,
    cursor: HashMap<String, usize>,
    warnings: HashMap<String, String>,
}
static SWEEP: Mutex<Option<Sweep>> = Mutex::new(None);

fn warn_once(ws: &Workspace, key: String, reason: &str) {
    if let Ok(mut guard) = SWEEP.lock() {
        let state = guard.get_or_insert_with(Sweep::default);
        if state.warnings.get(&key).is_some_and(|old| old == reason) {
            return;
        }
        // Keep the process-local alert set bounded. No DB writes in this backstop.
        if state.warnings.len() >= 2048 {
            state.warnings.clear();
        }
        state.warnings.insert(key.clone(), reason.into());
        db::append_swarm_log(ws, "WARN", "ephemeral-cleanup", &format!("{key}: {reason}"));
    }
}

fn sweep_host(ws: &Workspace, host: &str) {
    let workspace = workspace_id(ws);
    let result = scan_command(host, "list", &workspace, None);
    let key = format!("host {host}");
    let Ok(output) = result else {
        warn_once(ws, key, "managed-container discovery unavailable");
        return;
    };
    if !output.status.success() {
        warn_once(
            ws,
            key,
            "managed-container discovery failed or identity mismatch; no stop attempted",
        );
        return;
    }
    let Ok(text) = std::str::from_utf8(&output.stdout) else {
        warn_once(ws, key, "invalid Docker inventory");
        return;
    };
    let Some(ids) = parse_inventory(text) else {
        warn_once(ws, key, "invalid managed identity; no stop attempted");
        return;
    };
    if ids.is_empty() {
        return;
    }
    // One candidate per turn, rotating past active/missing rows so neither can
    // starve an ended generation. All subprocesses bounded, off collector.
    let candidate = {
        let Ok(mut guard) = SWEEP.lock() else {
            return;
        };
        let state = guard.get_or_insert_with(Sweep::default);
        let next = state.cursor.entry(host.into()).or_default();
        let len = ids.len();
        let value = ids.into_iter().nth(*next % len);
        *next = next.wrapping_add(1);
        value
    };
    let Some(id) = candidate else {
        return;
    };
    let key = format!("host {host} job {} generation {}", id.id, id.generation);
    // Open directly read-only; never run migrations, peer sync or DB writes.
    let conn = rusqlite::Connection::open_with_flags(
        &ws.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    );
    let Ok(conn) = conn else {
        warn_once(ws, key, "job registry unavailable; no stop attempted");
        return;
    };
    if conn.busy_timeout(Duration::from_millis(250)).is_err() {
        return;
    }
    let Ok(job) = jobs::get_job(&conn, id.id) else {
        warn_once(
            ws,
            key,
            "job registry missing or unreadable; no stop attempted",
        );
        return;
    };
    if job.host != host
        || job.unit_name != id.unit
        || generation(&job.unit_name) != Some(id.generation.as_str())
    {
        warn_once(ws, key, "job/host/generation mismatch; no stop attempted");
        return;
    }
    drop(conn);
    if !jobs::ephemeral_cleanup_job_ended(&job, Instant::now() + Duration::from_secs(4)) {
        return;
    }
    match scan_command(host, "cleanup", &workspace, Some(&id)) {
        Ok(out) if out.status.success() => db::append_swarm_log(
            ws,
            "INFO",
            "ephemeral-cleanup",
            &format!("{key}: no running owned container observed (not lease proof)"),
        ),
        _ => warn_once(
            ws,
            key,
            "owned-container stop/verification pending; inspect exact generation",
        ),
    }
}

/// Call from collect_pass. Do not run Docker/SSH/DB work on the collector; a
/// single bounded host sweep task is scheduled independently of its ticks.
/// Tests never schedule the production worker.
pub(crate) fn schedule_sweep(ws: &Workspace) {
    if crate::config::is_test_env_isolation_active() || crate::tmux::is_test_tmux_isolation_active()
    {
        return;
    }
    let hosts: Vec<String> = std::iter::once("local".into())
        .chain(ws.config.remote_hosts.iter().map(|h| h.host.clone()))
        .collect();
    let host = {
        let Ok(mut guard) = SWEEP.try_lock() else {
            return;
        };
        let state = guard.get_or_insert_with(Sweep::default);
        if state.active || state.last.is_some_and(|t| t.elapsed() < SWEEP_INTERVAL) {
            return;
        }
        let host = hosts[state.host_index % hosts.len()].clone();
        state.host_index = state.host_index.wrapping_add(1);
        state.active = true;
        state.last = Some(Instant::now());
        host
    };
    let ws = ws.clone();
    if std::thread::Builder::new()
        .name("ephemeral-cleanup".into())
        .spawn(move || {
            // Always clear the scheduling flag even if a worker unwinds.
            struct Reset;
            impl Drop for Reset {
                fn drop(&mut self) {
                    if let Ok(mut g) = SWEEP.lock() {
                        if let Some(s) = g.as_mut() {
                            s.active = false;
                        }
                    }
                }
            }
            let _reset = Reset;
            sweep_host(&ws, &host);
        })
        .is_err()
    {
        if let Ok(mut g) = SWEEP.lock() {
            if let Some(s) = g.as_mut() {
                s.active = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    const GEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const WS: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const ID: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    fn unit() -> String {
        format!("peerswarm-build-r1-{GEN}.service")
    }

    #[test]
    fn generation_and_inventory_are_exact() {
        assert_eq!(generation(&unit()), Some(GEN));
        assert!(generation("legacy.service").is_none());
        assert!(generation(&format!("wrong/r1-r1-{GEN}.service")).is_none());
        assert_eq!(
            parse_inventory(&format!("1|{}|{GEN}\n1|{}|{GEN}\n", unit(), unit()))
                .unwrap()
                .len(),
            1
        );
        assert!(parse_inventory(&format!("1|{}|other\n", unit())).is_none());
        assert!(parse_inventory(&format!("1|{}|{GEN}|extra\n", unit())).is_none());
        assert!(parse_inventory(&format!("0|{}|{GEN}\n", unit())).is_none());
        assert!(parse_inventory("").unwrap().is_empty());
    }

    #[test]
    fn stop_post_literal_identity_and_bounded_nonfatal_argv() {
        let prop = stop_post_argv(WS, 99, &unit(), "/x/with space-%x-\"/receipt").unwrap();
        assert!(prop.starts_with(
            "--property=ExecStopPost=-:/usr/bin/env timeout --kill-after=2s 23s bash -c "
        ));
        assert!(prop.contains(&format!(
            "peerswarm-ephemeral cleanup \"{WS}\" \"99\" \"{}\" \"{GEN}\"",
            unit()
        )));
        assert!(prop.contains("/x/with space-%%x-\\\"/receipt"));
        assert!(stop_post_argv(WS, 99, "old.service", "/receipt").is_none());
    }

    // Mock Docker exclusively: path contains a private executable named docker;
    // no real Docker daemon, systemd invocation or live registry is accessed.
    fn mock(case: &str, mode: &str) -> (Output, bool, bool) {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("docker");
        let receipt = root.path().join("receipt");
        fs::write(
            &path,
            r#"#!/bin/bash
set -eu
[[ "$1" == --host && "$2" == unix:///var/run/docker.sock ]] || exit 71
shift 2
case "$1" in
  ps)
    [[ "$CASE" != daemon_down ]] || exit 1
    if [[ ! -e "$ROOT/stopped" ]]; then echo "$ID"; fi ;;
  inspect)
    [[ "${@: -1}" == "$ID" ]] || exit 72
    [[ "$CASE" != inspect_fail ]] || exit 1
    w="$WS"; j=99; u="$UNIT"; g="$GEN"; r=no; actual="$ID"; run=true
    case "$CASE" in
      foreign) w=wrong ;;
      generation) g=dddddddddddddddddddddddddddddddd ;;
      restart) r=always ;;
      wrong_id) actual=dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd ;;
      inactive) run=false ;;
      wrong_job) j=100 ;;
    esac
    printf '%s|ephemeral-job|%s|%s|%s|%s|%s|%s\n' "$actual" "$w" "$j" "$u" "$g" "$r" "$run" ;;
  stop)
    [[ "$2" == -t && "$3" == 15 && "$4" == "$ID" && $# == 4 ]] || exit 73
    : > "$ROOT/stop-called"
    [[ "$CASE" != stop_fail ]] || exit 1
    : > "$ROOT/stopped"
    [[ "$CASE" != autoremove_race ]] || exit 1 ;;
  *) exit 74 ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        let out = Command::new("/bin/bash")
            .args([
                "-c",
                SCRIPT,
                "test",
                mode,
                WS,
                "99",
                &unit(),
                GEN,
                receipt.to_str().unwrap(),
            ])
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", root.path().display()))
            .env("ROOT", root.path())
            .env("CASE", case)
            .env("ID", ID)
            .env("WS", WS)
            .env("UNIT", unit())
            .env("GEN", GEN)
            .output()
            .unwrap();
        (
            out,
            root.path().join("stop-called").exists(),
            receipt.exists(),
        )
    }

    #[test]
    fn stopped_owned_container_and_autoremove_race_are_observations() {
        for case in ["normal", "autoremove_race"] {
            let (out, called, receipt) = mock(case, "cleanup");
            assert!(
                out.status.success(),
                "{case}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert!(called && receipt);
            assert!(String::from_utf8_lossy(&out.stderr).contains("not lease proof"));
        }
    }

    #[test]
    fn wrong_identity_or_unknown_daemon_never_stops() {
        for case in [
            "foreign",
            "generation",
            "restart",
            "wrong_id",
            "inactive",
            "wrong_job",
            "daemon_down",
            "inspect_fail",
        ] {
            let (out, called, receipt) = mock(case, "cleanup");
            assert!(!out.status.success() && !called && !receipt, "{case}");
        }
    }

    #[test]
    fn failed_stop_still_running_is_pending_and_inventory_never_stops() {
        let (out, called, receipt) = mock("stop_fail", "cleanup");
        assert!(!out.status.success() && called && !receipt);
        let (out, called, receipt) = mock("normal", "list");
        assert!(out.status.success() && !called && !receipt);
        assert_eq!(
            parse_inventory(std::str::from_utf8(&out.stdout).unwrap())
                .unwrap()
                .len(),
            1
        );
    }
}
