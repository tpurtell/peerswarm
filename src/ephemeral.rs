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
pub(crate) const HOOK_TOTAL_SECS: u64 = 25;
const HOOK_KILL_GRACE_SECS: u64 = 2;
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

/// systemd-run transient ExecStopPost properties are split with
/// EXTRACT_UNQUOTE|EXTRACT_CUNESCAPE and stored as literal argv over D-Bus.
/// Unlike textual unit files, these properties do not expand percent specifiers.
/// The `:` executable prefix suppresses environment substitution; the complete
/// fixed script is one literal argv for bash.
fn unit_quote(value: &str) -> String {
    let text = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t");
    format!("\"{text}\"")
}

pub(crate) fn stop_post_property(
    ws: &Workspace,
    job_id: i64,
    unit: &str,
    receipt: &str,
) -> Option<String> {
    stop_post_property_with_budget(ws, job_id, unit, receipt, HOOK_TOTAL_SECS)
}

pub(crate) fn stop_post_property_with_budget(
    ws: &Workspace,
    job_id: i64,
    unit: &str,
    receipt: &str,
    total_secs: u64,
) -> Option<String> {
    if crate::config::is_test_env_isolation_active() || crate::tmux::is_test_tmux_isolation_active()
    {
        return None;
    }
    stop_post_argv(&workspace_id(ws), job_id, unit, receipt, total_secs)
}

fn stop_post_argv(
    workspace: &str,
    job_id: i64,
    unit: &str,
    receipt: &str,
    total_secs: u64,
) -> Option<String> {
    let gen = generation(unit)?;
    let timeout_secs = total_secs
        .min(HOOK_TOTAL_SECS)
        .checked_sub(HOOK_KILL_GRACE_SECS)?;
    if timeout_secs == 0 {
        return None;
    }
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
    Some(format!("--property=ExecStopPost=-:/usr/bin/env timeout --kill-after=2s {timeout_secs}s bash -c {} peerswarm-ephemeral cleanup {args}", unit_quote(SCRIPT)))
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
    sweep_host_with(ws, host, scan_command, jobs::ephemeral_cleanup_job_ended);
}

fn sweep_host_with(
    ws: &Workspace,
    host: &str,
    mut scan: impl FnMut(&str, &str, &str, Option<&Identity>) -> std::io::Result<Output>,
    job_ended: impl FnOnce(&crate::models::JobRecord, Instant) -> bool,
) {
    let workspace = workspace_id(ws);
    let result = scan(host, "list", &workspace, None);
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
    if !output.stderr.is_empty() {
        // Do not include daemon-controlled labels/strings in logs.
        warn_once(
            ws,
            key.clone(),
            "discovery skipped an invalid or unavailable container",
        );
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
    if !job_ended(&job, Instant::now() + Duration::from_secs(4)) {
        return;
    }
    match scan(host, "cleanup", &workspace, Some(&id)) {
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
        let prop = stop_post_argv(
            WS,
            99,
            &unit(),
            "/x/with space-%x-\"/receipt",
            HOOK_TOTAL_SECS,
        )
        .unwrap();
        assert!(prop.starts_with(
            "--property=ExecStopPost=-:/usr/bin/env timeout --kill-after=2s 23s bash -c "
        ));
        assert!(prop.contains(&format!(
            "peerswarm-ephemeral cleanup \"{WS}\" \"99\" \"{}\" \"{GEN}\"",
            unit()
        )));
        assert!(prop.contains("/x/with space-%x-\\\"/receipt"));
        assert!(stop_post_argv(WS, 99, "old.service", "/receipt", HOOK_TOTAL_SECS).is_none());
    }

    // Mock Docker exclusively: path contains a private executable named docker;
    // no real Docker daemon, systemd invocation or live registry is accessed.
    fn mock(case: &str, mode: &str) -> (Output, bool, bool) {
        let (out, called, receipt) = mock_impl(case, mode, false);
        (out, called, receipt.is_some())
    }

    // Decode the emitted subset of systemd's EXTRACT_UNQUOTE|EXTRACT_CUNESCAPE:
    // words, double quotes and C-escapes. Percent is a literal byte, not an
    // expansion. Reject unsupported escape sequences instead of hiding defects.
    fn decode_transient_property(property: &str) -> Vec<String> {
        let source = property.strip_prefix("--property=ExecStopPost=-:").unwrap();
        let mut args = Vec::new();
        let mut word = String::new();
        let mut quoted = false;
        let mut started = false;
        let mut chars = source.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '"' => {
                    quoted = !quoted;
                    started = true;
                }
                '\\' => {
                    word.push(match chars.next().unwrap() {
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        '\\' => '\\',
                        '"' => '"',
                        other => panic!("unexpected C escape {other}"),
                    });
                    started = true;
                }
                ch if ch.is_ascii_whitespace() && !quoted => {
                    if started {
                        args.push(std::mem::take(&mut word));
                        started = false;
                    }
                }
                ch => {
                    word.push(ch);
                    started = true;
                }
            }
        }
        assert!(!quoted);
        if started {
            args.push(word);
        }
        args
    }

    fn mock_impl(case: &str, mode: &str, decode_hook: bool) -> (Output, bool, Option<String>) {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("docker");
        let receipt = root.path().join("receipt %x-\"\\ end");
        fs::write(
            &path,
            r#"#!/bin/bash
set -eu
[[ "$1" == --host && "$2" == unix:///var/run/docker.sock ]] || exit 71
shift 2
case "$1" in
  ps)
    [[ "$CASE" != daemon_down ]] || exit 1
    if [[ ! -e "$ROOT/stopped" ]]; then
      if [[ "$CASE" == mixed_inventory ]]; then echo invalid-id; fi
      echo "$ID"
    fi ;;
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
        let mut command = if decode_hook {
            assert_eq!(mode, "cleanup");
            let prop = stop_post_argv(WS, 99, &unit(), receipt.to_str().unwrap(), HOOK_TOTAL_SECS)
                .unwrap();
            // The remote systemd-run property traverses one shell-quoted argv
            // first. Decode that layer with a local shell, no SSH/systemd.
            let encoded = Command::new("/bin/bash")
                .args(["-c", &format!("printf '%s' {}", shell_quote(&prop))])
                .output()
                .unwrap();
            assert!(encoded.status.success());
            assert_eq!(encoded.stdout, prop.as_bytes());
            let decoded = decode_transient_property(std::str::from_utf8(&encoded.stdout).unwrap());
            assert_eq!(
                decoded,
                [
                    "/usr/bin/env",
                    "timeout",
                    "--kill-after=2s",
                    "23s",
                    "bash",
                    "-c",
                    SCRIPT,
                    "peerswarm-ephemeral",
                    "cleanup",
                    WS,
                    "99",
                    &unit(),
                    GEN,
                    receipt.to_str().unwrap(),
                ]
            );
            let mut command = Command::new(&decoded[0]);
            command.args(&decoded[1..]);
            command
        } else {
            let mut command = Command::new("/bin/bash");
            command.args([
                "-c",
                SCRIPT,
                "test",
                mode,
                WS,
                "99",
                &unit(),
                GEN,
                receipt.to_str().unwrap(),
            ]);
            command
        };
        let out = command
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
            fs::read_to_string(receipt).ok(),
        )
    }

    #[test]
    fn decoded_transient_property_writes_exact_literal_receipt() {
        let (out, called, receipt) = mock_impl("normal", "cleanup", true);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(called);
        assert_eq!(
            receipt.unwrap(),
            format!(
                "peerswarm-ephemeral-observation-v1 {WS} 99 {} {GEN} no-running-observed\n",
                unit()
            )
        );
        assert!(String::from_utf8_lossy(&out.stderr).contains(&format!("job 99 generation {GEN}")));
    }

    #[test]
    fn list_skips_malformed_container_but_cleanup_fails_closed() {
        let (out, called, receipt) = mock("mixed_inventory", "list");
        assert!(out.status.success() && !called && !receipt);
        assert!(String::from_utf8_lossy(&out.stderr).contains("non-full Docker ID"));
        assert_eq!(
            parse_inventory(std::str::from_utf8(&out.stdout).unwrap())
                .unwrap()
                .len(),
            1
        );
        let (out, called, receipt) = mock("mixed_inventory", "cleanup");
        assert!(!out.status.success() && !called && !receipt);
        let (out, called, receipt) = mock("foreign", "list");
        assert!(out.status.success() && !called && !receipt && out.stdout.is_empty());
    }

    #[test]
    fn sweep_host_db_gate_refuses_missing_row_wrong_host_and_generation() {
        use std::cell::Cell;
        use std::os::unix::process::ExitStatusExt;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("repo");
        fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "ephemeral-sweep-fixture"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"
[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        let run = |row_present: bool,
                   host: &str,
                   row_unit: &str,
                   ended: bool,
                   expected_gate: bool,
                   expected_cleanup: bool| {
            conn.execute("DELETE FROM jobs WHERE id=99", []).unwrap();
            if row_present {
                conn.execute("INSERT INTO jobs (id,name,unit_name,host,workdir,command,log_path,exit_file,started_at,status,exec_mode) VALUES (99,'fixture',?1,?2,'.','true','log','exit',CURRENT_TIMESTAMP,'failed','local')", rusqlite::params![row_unit, host]).unwrap();
            }
            let calls = Cell::new(0);
            let gate = Cell::new(false);
            sweep_host_with(
                &ws,
                "local",
                |h, mode, workspace, identity| {
                    assert_eq!(h, "local");
                    assert_eq!(workspace, workspace_id(&ws));
                    calls.set(calls.get() + 1);
                    let stdout = if mode == "list" {
                        assert!(identity.is_none());
                        format!("99|{}|{GEN}\n", unit()).into_bytes()
                    } else {
                        assert_eq!(mode, "cleanup");
                        let id = identity.unwrap();
                        assert_eq!(id.id, 99);
                        assert_eq!(id.unit, unit());
                        assert_eq!(id.generation, GEN);
                        Vec::new()
                    };
                    Ok(Output {
                        status: std::process::ExitStatus::from_raw(0),
                        stdout,
                        stderr: Vec::new(),
                    })
                },
                |job, _deadline| {
                    assert_eq!(job.id, 99);
                    gate.set(true);
                    ended
                },
            );
            assert_eq!(gate.get(), expected_gate);
            assert_eq!(calls.get(), if expected_cleanup { 2 } else { 1 });
        };
        run(false, "local", &unit(), true, false, false);
        run(true, "foreign", &unit(), true, false, false);
        let wrong = unit().replace(GEN, "dddddddddddddddddddddddddddddddd");
        run(true, "local", &wrong, true, false, false);
        run(true, "local", &unit(), false, true, false);
        run(true, "local", &unit(), true, true, true);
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
