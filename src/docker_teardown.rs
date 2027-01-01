//! Labelled Docker container teardown for durable jobs (remote SSH and local).
//!
//! Containers launched inside a durable job run under `dockerd`'s cgroup rather
//! than the job's transient systemd unit cgroup, so `systemctl --user stop`
//! kills only the `docker run` CLI client while the container can keep running.
//! This module discovers running containers carrying `io.peerswarm.job_id=<id>`
//! (and fallback `io.peerswarm.unit=<unit>`), verifies ownership, executes
//! `docker stop -t <grace>` with `docker kill` fallback + bounded `docker wait`,
//! and verifies `docker ps` returns empty before any lease is released.

use crate::config::Workspace;
use crate::tmux::shell_quote;
use std::ffi::OsStr;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

pub const REMOTE_MARKER: &str = "PEERSWARM_DOCKER_TEARDOWN";
const SCRIPT: &str = include_str!("docker_teardown.sh");
const TEARDOWN_OUTPUT_CAP_BYTES: usize = 256 * 1024;

/// Result of stopping and verifying absence of job-owned labelled Docker containers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DockerTeardownCheck {
    /// Confirmed no running job-owned containers remain on the target host
    /// (including hosts where `docker` is not installed, or 0 matching containers existed).
    ConfirmedClear {
        /// Human-readable summary: e.g. `"no-docker"`, `"clear"`, or `"stopped count=1"`.
        detail: String,
    },
    /// At least one job-owned container is still running after stop/kill/wait, or was refused
    /// (e.g. non-empty restart policy). Callers MUST fail closed / keep leases fenced.
    StillRunning { reason: String },
    /// Could not verify container teardown (SSH error, timeout, Docker daemon error,
    /// malformed output, or inspect failure on a still-listed container). Callers MUST fail closed.
    Unknown { reason: String },
}

/// Parameters identifying the job-owned labelled Docker containers to stop and verify.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DockerTeardownParams<'a> {
    pub workspace_id: Option<&'a str>,
    pub job_id: Option<i64>,
    pub unit_name: Option<&'a str>,
    pub generation: Option<&'a str>,
    pub stop_grace_secs: u64,
    pub wait_timeout_secs: u64,
}

/// Derive bounded `(stop_grace_secs, wait_timeout_secs)` from remaining wall-clock budget
/// so `docker stop -t <grace>` + `docker kill` + `docker wait` + final `docker ps` fit cleanly.
pub fn compute_teardown_timeouts(remaining: Duration) -> (u64, u64) {
    let rem_secs = remaining.as_secs();
    let stop_grace = if rem_secs <= 3 {
        1
    } else if rem_secs <= 12 {
        (rem_secs / 2).clamp(1, 5)
    } else {
        rem_secs.saturating_sub(8).clamp(1, 10)
    };
    let wait_timeout = rem_secs.saturating_sub(stop_grace + 3).clamp(1, 10);
    (stop_grace, wait_timeout)
}

/// Construct the literal argv passed to `bash` for local or remote container teardown.
/// All dynamic values are passed strictly as positional arguments (never interpolated into code).
pub fn build_local_docker_teardown_args(params: &DockerTeardownParams<'_>) -> Vec<String> {
    let ws = params.workspace_id.unwrap_or("").trim();
    let jid = params
        .job_id
        .filter(|&id| id > 0)
        .map(|id| id.to_string())
        .unwrap_or_default();
    let unit = params.unit_name.unwrap_or("").trim();
    let gen = params.generation.unwrap_or("").trim();
    let stop_grace = params.stop_grace_secs.max(1).to_string();
    let wait_timeout = params.wait_timeout_secs.max(1).to_string();
    vec![
        "-c".to_string(),
        SCRIPT.to_string(),
        REMOTE_MARKER.to_string(),
        ws.to_string(),
        jid,
        unit.to_string(),
        gen.to_string(),
        stop_grace,
        wait_timeout,
    ]
}

/// Construct the shell-quoted remote command string sent over SSH.
pub fn build_remote_docker_teardown_cmd(params: &DockerTeardownParams<'_>) -> String {
    let mut parts = vec!["bash".to_string()];
    for arg in build_local_docker_teardown_args(params) {
        parts.push(shell_quote(&arg));
    }
    parts.join(" ")
}

fn find_marker_value(text: &str) -> Option<&str> {
    let prefix = format!("{REMOTE_MARKER}=");
    text.lines()
        .rev()
        .map(str::trim)
        .find_map(|line| line.strip_prefix(&prefix))
}

/// Parse the output of `docker_teardown.sh` (local or over SSH) fail-closed.
pub fn parse_docker_teardown_output(out: &Output) -> DockerTeardownCheck {
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);

    if out.status.success() {
        match find_marker_value(&stdout) {
            Some("NO_DOCKER") => DockerTeardownCheck::ConfirmedClear {
                detail: "no-docker".to_string(),
            },
            Some("CLEAR") => DockerTeardownCheck::ConfirmedClear {
                detail: "clear".to_string(),
            },
            Some(val) if val.starts_with("STOPPED") => DockerTeardownCheck::ConfirmedClear {
                detail: val.to_ascii_lowercase(),
            },
            other => DockerTeardownCheck::Unknown {
                reason: format!(
                    "unexpected docker teardown output (marker={other:?}, stdout={:?})",
                    stdout.trim()
                ),
            },
        }
    } else {
        if let Some(val) = find_marker_value(&stderr).or_else(|| find_marker_value(&stdout)) {
            if let Some(rest) = val.strip_prefix("STILL_RUNNING") {
                let detail = rest.trim();
                let reason = if detail.is_empty() {
                    "labelled Docker container(s) still running after stop/kill/wait".to_string()
                } else {
                    format!("labelled Docker container(s) still running: {detail}")
                };
                return DockerTeardownCheck::StillRunning { reason };
            }
            if let Some(rest) = val.strip_prefix("ERROR") {
                let detail = rest.trim();
                let stderr_trimmed = stderr.trim();
                let reason = if detail.is_empty() {
                    format!("docker teardown failed: {stderr_trimmed}")
                } else {
                    detail.to_string()
                };
                return DockerTeardownCheck::Unknown { reason };
            }
        }
        let err_tail = stderr.trim();
        let reason = if err_tail.is_empty() {
            format!("docker teardown exited with status {:?}", out.status.code())
        } else {
            format!(
                "docker teardown exited with status {:?}: {err_tail}",
                out.status.code()
            )
        };
        DockerTeardownCheck::Unknown { reason }
    }
}

/// Build the shell-quoted remote command string for job-owned labelled Docker teardown, or
/// return `Err(DockerTeardownCheck::Unknown { .. })` when `deadline` has already expired.
pub(crate) fn build_remote_job_teardown_command(
    ws: &Workspace,
    host: &str,
    job_id: i64,
    unit_name: &str,
    deadline: Instant,
) -> Result<String, DockerTeardownCheck> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(DockerTeardownCheck::Unknown {
            reason: format!(
                "remote docker container teardown deadline already expired for job #{job_id} on {host}"
            ),
        });
    }
    let ws_id = crate::ephemeral::workspace_id(ws);
    let unit_trimmed = unit_name.trim();
    let generation = crate::ephemeral::generation(unit_trimmed);
    let (stop_grace_secs, wait_timeout_secs) = compute_teardown_timeouts(remaining);
    let params = DockerTeardownParams {
        workspace_id: Some(&ws_id),
        job_id: (job_id > 0).then_some(job_id),
        unit_name: (!unit_trimmed.is_empty()).then_some(unit_trimmed),
        generation,
        stop_grace_secs,
        wait_timeout_secs,
    };
    Ok(build_remote_docker_teardown_cmd(&params))
}

/// Stop and verify absence of all running Docker containers labelled for `(job_id, unit_name)`
/// on remote host `host` over SSH, bounded strictly by `deadline`.
pub fn stop_and_verify_remote_job_containers(
    ws: &Workspace,
    host: &str,
    job_id: i64,
    unit_name: &str,
    deadline: Instant,
) -> DockerTeardownCheck {
    let remote_cmd = match build_remote_job_teardown_command(ws, host, job_id, unit_name, deadline)
    {
        Ok(cmd) => cmd,
        Err(check) => return check,
    };
    let Some(out) = crate::jobs::run_ssh_bounded(host, &remote_cmd, deadline) else {
        return DockerTeardownCheck::Unknown {
            reason: format!(
                "ssh timed out or failed to spawn during remote docker teardown for job #{job_id} on {host}"
            ),
        };
    };
    parse_docker_teardown_output(&out)
}

/// Stop and verify absence of all running local Docker containers labelled for `(job_id, unit_name)`,
/// bounded strictly by `deadline`. Skips live host Docker probing when test isolation is active.
pub fn stop_and_verify_local_job_containers(
    ws: &Workspace,
    job_id: i64,
    unit_name: &str,
    deadline: Instant,
) -> DockerTeardownCheck {
    if crate::config::is_test_env_isolation_active()
        || crate::tmux::is_test_tmux_isolation_active()
    {
        return DockerTeardownCheck::ConfirmedClear {
            detail: "test-isolated".to_string(),
        };
    }
    let ws_id = crate::ephemeral::workspace_id(ws);
    let unit_trimmed = unit_name.trim();
    stop_and_verify_local_job_containers_with_path(
        Some(&ws_id),
        (job_id > 0).then_some(job_id),
        (!unit_trimmed.is_empty()).then_some(unit_trimmed),
        deadline,
        None,
    )
}

pub(crate) fn stop_and_verify_local_job_containers_with_path(
    workspace_id: Option<&str>,
    job_id: Option<i64>,
    unit_name: Option<&str>,
    deadline: Instant,
    path_override: Option<&OsStr>,
) -> DockerTeardownCheck {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return DockerTeardownCheck::Unknown {
            reason: "local docker container teardown deadline already expired".to_string(),
        };
    }
    let unit_trimmed = unit_name.map(str::trim).filter(|u| !u.is_empty());
    let generation = unit_trimmed.and_then(crate::ephemeral::generation);
    let (stop_grace_secs, wait_timeout_secs) = compute_teardown_timeouts(remaining);
    let params = DockerTeardownParams {
        workspace_id,
        job_id: job_id.filter(|&id| id > 0),
        unit_name: unit_trimmed,
        generation,
        stop_grace_secs,
        wait_timeout_secs,
    };
    let args = build_local_docker_teardown_args(&params);
    let bash_bin = if Path::new("/bin/bash").exists() {
        "/bin/bash"
    } else {
        "bash"
    };
    let mut cmd = Command::new(bash_bin);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(path) = path_override {
        cmd.env("PATH", path);
    }
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            return DockerTeardownCheck::Unknown {
                reason: format!("failed spawning bash for local docker teardown: {err}"),
            };
        }
    };
    let pgid = child.id() as i32;
    match crate::jobs::wait_child_with_output_bounded_inner(
        child,
        pgid,
        deadline,
        Duration::from_millis(50),
        Duration::from_millis(25),
        Some(TEARDOWN_OUTPUT_CAP_BYTES),
        None,
        true,
        false,
    ) {
        crate::jobs::BoundedSshOutcome::Output(out) => parse_docker_teardown_output(&out),
        crate::jobs::BoundedSshOutcome::TimedOut => DockerTeardownCheck::Unknown {
            reason: "local docker container teardown timed out".to_string(),
        },
        crate::jobs::BoundedSshOutcome::OutputExceeded { stream } => DockerTeardownCheck::Unknown {
            reason: format!("local docker teardown {stream} exceeded capture cap"),
        },
        crate::jobs::BoundedSshOutcome::Interrupted(sig) => DockerTeardownCheck::Unknown {
            reason: format!("local docker teardown interrupted by signal {sig}"),
        },
        crate::jobs::BoundedSshOutcome::SpawnFailed(err) => DockerTeardownCheck::Unknown {
            reason: format!("local docker teardown failed: {err}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;

    const WS_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const WS_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const GEN_A: &str = "11111111111111111111111111111111";
    const CID_1: &str = "1111111111111111111111111111111111111111111111111111111111111111";
    const CID_2: &str = "2222222222222222222222222222222222222222222222222222222222222222";
    const CID_FOREIGN: &str = "3333333333333333333333333333333333333333333333333333333333333333";

    fn unit_a() -> String {
        format!("peerswarm-cuteafd-spark-r1-{GEN_A}.service")
    }

    fn write_exec(path: &Path, body: &str) {
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn test_compute_teardown_timeouts_bounds() {
        assert_eq!(compute_teardown_timeouts(Duration::from_secs(70)), (10, 10));
        assert_eq!(compute_teardown_timeouts(Duration::from_secs(20)), (10, 7));
        assert_eq!(compute_teardown_timeouts(Duration::from_secs(10)), (5, 2));
        assert_eq!(compute_teardown_timeouts(Duration::from_secs(2)), (1, 1));
    }

    #[test]
    fn test_build_remote_cmd_contains_marker_and_shell_quotes_args() {
        let params = DockerTeardownParams {
            workspace_id: Some(WS_A),
            job_id: Some(28095),
            unit_name: Some("peerswarm-test-'quoted'.service"),
            generation: None,
            stop_grace_secs: 8,
            wait_timeout_secs: 6,
        };
        let cmd = build_remote_docker_teardown_cmd(&params);
        assert!(cmd.starts_with("bash -c "), "unexpected cmd prefix: {cmd}");
        assert!(cmd.contains(REMOTE_MARKER));
        assert!(cmd.contains(WS_A));
        assert!(cmd.contains("28095"));
        assert!(cmd.contains(" 8 6"));
        // Single quote inside unit name must be safely shell-escaped, never raw.
        assert!(cmd.contains("peerswarm-test-"));
        assert!(!cmd.contains("peerswarm-test-'quoted'"));
    }

    #[test]
    fn test_parse_output_variants() {
        let mk = |code: i32, stdout: &str, stderr: &str| Output {
            status: std::process::ExitStatus::from_raw(code << 8),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
        };
        assert_eq!(
            parse_docker_teardown_output(&mk(0, "PEERSWARM_DOCKER_TEARDOWN=NO_DOCKER\n", "")),
            DockerTeardownCheck::ConfirmedClear {
                detail: "no-docker".into()
            }
        );
        assert_eq!(
            parse_docker_teardown_output(&mk(0, "PEERSWARM_DOCKER_TEARDOWN=CLEAR\n", "")),
            DockerTeardownCheck::ConfirmedClear {
                detail: "clear".into()
            }
        );
        assert_eq!(
            parse_docker_teardown_output(&mk(
                0,
                "PEERSWARM_DOCKER_TEARDOWN=STOPPED count=2\n",
                ""
            )),
            DockerTeardownCheck::ConfirmedClear {
                detail: "stopped count=2".into()
            }
        );
        // Exit 0 without expected marker MUST fail closed as Unknown.
        assert!(matches!(
            parse_docker_teardown_output(&mk(0, "something else\n", "")),
            DockerTeardownCheck::Unknown { .. }
        ));
        // Non-zero with STILL_RUNNING marker -> StillRunning.
        assert!(matches!(
            parse_docker_teardown_output(&mk(
                1,
                "",
                "PEERSWARM_DOCKER_TEARDOWN=STILL_RUNNING ids=111111111111\n"
            )),
            DockerTeardownCheck::StillRunning { reason } if reason.contains("111111111111")
        ));
        // Non-zero with ERROR marker -> Unknown.
        assert!(matches!(
            parse_docker_teardown_output(&mk(
                1,
                "",
                "PEERSWARM_DOCKER_TEARDOWN=ERROR docker ps (job_id) failed\n"
            )),
            DockerTeardownCheck::Unknown { reason } if reason.contains("docker ps")
        ));
        // SSH 255 transport error -> Unknown.
        assert!(matches!(
            parse_docker_teardown_output(&mk(255, "", "ssh: connect to host rhea: Connection timed out\n")),
            DockerTeardownCheck::Unknown { reason } if reason.contains("Connection timed out")
        ));
    }

    #[test]
    fn test_missing_docker_binary_is_clean_noop() {
        let tmp = tempfile::tempdir().unwrap();
        let empty_bin = tmp.path().join("empty-bin");
        fs::create_dir_all(&empty_bin).unwrap();
        let check = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(28095),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(5),
            Some(empty_bin.as_os_str()),
        );
        assert_eq!(
            check,
            DockerTeardownCheck::ConfirmedClear {
                detail: "no-docker".into()
            }
        );
    }

    #[test]
    fn test_job_id_and_unit_fallback_stop_wait_and_skip_foreign_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let state = tmp.path().join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        let log = state.join("docker.log");
        let unit = unit_a();

        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
[[ "${{1:-}}" == "--host" && "${{2:-}}" == "unix:///var/run/docker.sock" ]] || exit 71
shift 2
sub="$1"; shift
printf '%s %s\n' "$sub" "$*" >> {log}
case "$sub" in
  ps)
    filter=""
    while [[ $# -gt 0 ]]; do
      if [[ "$1" == "--filter" ]]; then filter="$2"; shift 2; else shift; fi
    done
    if [[ "$filter" == "label=io.peerswarm.job_id=28095" ]]; then
      [[ ! -f {state}/stopped_{cid1} ]] && echo "{cid1}" || true
      echo "{cid_foreign}"
    elif [[ "$filter" == "label=io.peerswarm.unit={unit}" ]]; then
      [[ ! -f {state}/stopped_{cid2} ]] && echo "{cid2}" || true
    fi
    ;;
  inspect)
    target="${{@: -1}}"
    case "$target" in
      {cid1})
        # Lightweight container carrying ONLY io.peerswarm.job_id (no managed/workspace/unit/gen)
        echo "{cid1}|||28095|||no|true"
        ;;
      {cid2})
        # Fallback container carrying ONLY io.peerswarm.unit
        echo "{cid2}||||{unit}||no|true"
        ;;
      {cid_foreign})
        # Foreign workspace container with same numeric job_id -> MUST be skipped!
        echo "{cid_foreign}|ephemeral-job|{ws_b}|28095|other.service|{gen}|no|true"
        ;;
      *) exit 1 ;;
    esac
    ;;
  stop)
    target="${{@: -1}}"
    : > "{state}/stopped_$target"
    ;;
  wait)
    exit 0
    ;;
  *) exit 72 ;;
esac
"#,
                log = shell_quote(&log.display().to_string()),
                state = shell_quote(&state.display().to_string()),
                cid1 = CID_1,
                cid2 = CID_2,
                cid_foreign = CID_FOREIGN,
                unit = unit,
                ws_b = WS_B,
                gen = GEN_A,
            ),
        );

        let check = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(28095),
            Some(&unit),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert_eq!(
            check,
            DockerTeardownCheck::ConfirmedClear {
                detail: "stopped count=2".into()
            }
        );

        let calls = fs::read_to_string(&log).unwrap();
        assert!(calls.contains(&format!("stop -t ")) && calls.contains(CID_1));
        assert!(calls.contains(&format!("wait {CID_1}")));
        assert!(calls.contains(CID_2));
        assert!(calls.contains(&format!("wait {CID_2}")));
        assert!(
            !calls.contains(&format!("stop -t ")) || !calls.lines().any(|l| l.starts_with("stop ") && l.contains(CID_FOREIGN)),
            "foreign workspace container must NEVER be stopped: {calls}"
        );
        assert!(
            !calls.lines().any(|l| l.starts_with("kill ")),
            "docker kill should not run when docker stop already terminated containers: {calls}"
        );
    }

    #[test]
    fn test_kill_fallback_and_wait_when_container_survives_docker_stop() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let state = tmp.path().join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        let log = state.join("docker.log");

        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
[[ "${{1:-}}" == "--host" && "${{2:-}}" == "unix:///var/run/docker.sock" ]] || exit 71
shift 2
sub="$1"; shift
printf '%s %s\n' "$sub" "$*" >> {log}
case "$sub" in
  ps)
    filter=""
    while [[ $# -gt 0 ]]; do
      if [[ "$1" == "--filter" ]]; then filter="$2"; shift 2; else shift; fi
    done
    if [[ "$filter" == "label=io.peerswarm.job_id=42" && ! -f {state}/killed_{cid1} ]]; then
      echo "{cid1}"
    fi
    ;;
  inspect)
    echo "{cid1}|||42|||no|true"
    ;;
  stop)
    # Simulate container surviving `docker stop`
    exit 1
    ;;
  kill)
    target="${{@: -1}}"
    : > "{state}/killed_$target"
    ;;
  wait)
    exit 0
    ;;
  *) exit 72 ;;
esac
"#,
                log = shell_quote(&log.display().to_string()),
                state = shell_quote(&state.display().to_string()),
                cid1 = CID_1,
            ),
        );

        let check = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(42),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert_eq!(
            check,
            DockerTeardownCheck::ConfirmedClear {
                detail: "stopped count=1".into()
            }
        );

        let calls = fs::read_to_string(&log).unwrap();
        let stop_idx = calls.find(&format!("stop -t ")).expect("expected docker stop");
        let kill_idx = calls.find(&format!("kill {CID_1}")).expect("expected docker kill fallback");
        let wait_idx = calls.find(&format!("wait {CID_1}")).expect("expected docker wait");
        assert!(stop_idx < kill_idx && kill_idx < wait_idx, "expected stop -> kill -> wait order:\n{calls}");
    }

    #[test]
    fn test_already_exited_container_between_ps_and_stop_or_inspect_is_clean() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let state = tmp.path().join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();

        // Case A: disappears between `ps` and `inspect` (--rm race)
        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
shift 2
sub="$1"; shift
case "$sub" in
  ps)
    if [[ ! -f {state}/ps_seen ]]; then
      : > {state}/ps_seen
      echo "{cid1}"
    fi
    ;;
  inspect)
    echo "Error: No such container: {cid1}" >&2
    exit 1
    ;;
  *) exit 1 ;;
esac
"#,
                state = shell_quote(&state.display().to_string()),
                cid1 = CID_1,
            ),
        );
        let check_a = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(42),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert_eq!(
            check_a,
            DockerTeardownCheck::ConfirmedClear {
                detail: "clear".into()
            }
        );

        // Case B: disappears between `inspect` and `stop`/`wait` (--rm race)
        let _ = fs::remove_file(state.join("ps_seen"));
        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
shift 2
sub="$1"; shift
case "$sub" in
  ps)
    if [[ ! -f {state}/gone_before_stop ]]; then
      echo "{cid1}"
    fi
    ;;
  inspect)
    : > {state}/gone_before_stop
    echo "{cid1}|||42|||no|true"
    ;;
  stop|wait)
    echo "Error: No such container: {cid1}" >&2
    exit 1
    ;;
  *) exit 1 ;;
esac
"#,
                state = shell_quote(&state.display().to_string()),
                cid1 = CID_1,
            ),
        );
        let check_b = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(42),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert_eq!(
            check_b,
            DockerTeardownCheck::ConfirmedClear {
                detail: "stopped count=1".into()
            }
        );
    }

    #[test]
    fn test_still_running_container_fails_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        fs::create_dir_all(&bin).unwrap();

        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
shift 2
sub="$1"; shift
case "$sub" in
  ps) echo "{cid1}" ;;
  inspect) echo "{cid1}|||99|||no|true" ;;
  stop|kill|wait) exit 0 ;;
  *) exit 1 ;;
esac
"#,
                cid1 = CID_1,
            ),
        );

        let check = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(99),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert!(
            matches!(check, DockerTeardownCheck::StillRunning { ref reason } if reason.contains(&CID_1[..12])),
            "expected StillRunning fail-closed, got: {check:?}"
        );
    }

    #[test]
    fn test_restart_policy_and_daemon_error_fail_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        fs::create_dir_all(&bin).unwrap();

        // 1. Auto-restarting container -> StillRunning (must not kill or release)
        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
shift 2
sub="$1"; shift
case "$sub" in
  ps) echo "{cid1}" ;;
  inspect) echo "{cid1}|||99|||always|true" ;;
  *) exit 99 ;;
esac
"#,
                cid1 = CID_1,
            ),
        );
        let check_restart = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(99),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert!(
            matches!(check_restart, DockerTeardownCheck::StillRunning { ref reason } if reason.contains("restart policy always")),
            "expected StillRunning on auto-restart container, got: {check_restart:?}"
        );

        // 2. Docker daemon unreachable -> Unknown (fail closed)
        write_exec(
            &bin.join("docker"),
            "#!/bin/bash\necho 'Cannot connect to the Docker daemon' >&2\nexit 1\n",
        );
        let check_err = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(99),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        assert!(
            matches!(check_err, DockerTeardownCheck::Unknown { .. }),
            "expected Unknown on daemon error, got: {check_err:?}"
        );
    }

    #[test]
    fn test_missing_workspace_on_ephemeral_container_fails_closed_not_foreign() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let state = tmp.path().join("state");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        let stop_log = state.join("stop.log");
        let fmt_log = state.join("fmt.log");

        write_exec(
            &bin.join("docker"),
            &format!(
                r#"#!/bin/bash
set -eu
shift 2
sub="$1"; shift
case "$sub" in
  ps) echo "{cid1}" ;;
  inspect)
    fmt=""
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --format) fmt="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    printf '%s\n' "$fmt" >> {fmt_log}
    if [[ "$fmt" == *"index .Config.Labels"* ]]; then
      echo "{cid1}|ephemeral-job|<no value>|101|{unit}|{gen}|no|true"
    else
      echo "{cid1}|ephemeral-job||101|{unit}|{gen}|no|true"
    fi
    ;;
  stop|kill)
    echo "$sub $*" >> {stop_log}
    ;;
  *) exit 99 ;;
esac
"#,
                cid1 = CID_1,
                unit = unit_a(),
                gen = GEN_A,
                fmt_log = shell_quote(&fmt_log.display().to_string()),
                stop_log = shell_quote(&stop_log.display().to_string()),
            ),
        );

        let check = stop_and_verify_local_job_containers_with_path(
            Some(WS_A),
            Some(101),
            Some(&unit_a()),
            Instant::now() + Duration::from_secs(10),
            Some(bin.as_os_str()),
        );
        let fmt_used = fs::read_to_string(&fmt_log).unwrap();
        assert!(
            fmt_used.contains("with .Config.Labels") && !fmt_used.contains("index .Config.Labels"),
            "unexpected docker inspect format: {fmt_used}"
        );
        assert!(
            matches!(check, DockerTeardownCheck::Unknown { ref reason } if reason.contains("missing workspace label")),
            "absent workspace on ephemeral container must fail closed, got: {check:?}"
        );
        assert!(!stop_log.exists(), "must never stop ephemeral container missing workspace label");
    }
}
