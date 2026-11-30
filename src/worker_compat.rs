//! Coordinator-to-worker version and protocol compatibility checks (Council #36 Pre-B1).
//!
//! ## Versioning & Feature Negotiation Contract
//! - **`REMOTE_PROTOCOL_VERSION` (u32):** Bump ONLY on a breaking change to the coordinator-to-worker
//!   wire contract — e.g., incompatible changes to remote unit wrapper semantics, claim/fence lock
//!   layout, exit-file publication, `--sync` bundle protocol, or `worker-compat` CLI/JSON schema.
//! - **`WORKER_COMPAT_FEATURES` / `REQUIRED_WORKER_FEATURES`:** Add a new feature string for additive
//!   capabilities negotiated independently without breaking compatible minor-commit or cross-arch builds.
//! - **`git_sha`:** Informational diagnostic metadata ONLY — never fail compatibility solely because
//!   `git_sha` or `arch` differs between coordinator (e.g. `x86_64`) and worker (e.g. `aarch64`).
//!
//! ## Safe Rollout Order
//! Because older worker binaries do not implement `peerswarm worker-compat`, always deploy a new
//! binary to worker hosts (e.g. `maxq`) **FIRST** (exposing `worker-compat` with zero disruption to
//! running jobs), and deploy to the coordinator host (e.g. `raptor`) **SECOND**.

use crate::config::{HostRole, Workspace};
use crate::tmux::shell_quote;
use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Breaking wire-protocol version between coordinator and remote worker binaries.
pub const REMOTE_PROTOCOL_VERSION: u32 = 1;

/// Capabilities implemented by this binary when acting as a remote worker.
pub const WORKER_COMPAT_FEATURES: &[&str] = &["remote_unit_v1", "worker_startup_verify_v1"];

/// Capabilities required by this coordinator before dispatching any remote durable job.
pub const REQUIRED_WORKER_FEATURES: &[&str] = &["remote_unit_v1", "worker_startup_verify_v1"];

/// Bounded timeout for the coordinator's SSH `worker-compat` pre-check.
pub const WORKER_COMPAT_PROBE_TIMEOUT_SECS: u64 = 10;

/// Maximum allowed stdout/stderr size (bytes) read from the remote `worker-compat` probe.
/// Oversized replies fail closed immediately to protect coordinator memory and parsers.
pub const WORKER_COMPAT_MAX_OUTPUT_BYTES: usize = 8192;

/// Exit code emitted by `peerswarm worker-compat --verify-protocol ...` on incompatibility.
pub const EXIT_WORKER_COMPAT_MISMATCH: i32 = 78;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerCompatInfo {
    pub remote_protocol_version: u32,
    pub features: Vec<String>,
    pub arch: String,
    pub host_role: String,
    pub pkg_version: String,
    pub git_sha: String,
}

fn compile_time_git_sha() -> &'static str {
    option_env!("PEERSWARM_GIT_SHA").unwrap_or("unknown")
}

/// Resolve this host's role read-only without EVER opening, creating, or touching `peerswarm.db`.
fn detect_local_host_role_readonly(root: Option<&Path>) -> String {
    if let Ok(env_role) = std::env::var("PEERSWARM_HOST_ROLE") {
        let low = env_role.trim().to_ascii_lowercase();
        if matches!(low.as_str(), "worker" | "coordinator") {
            return low;
        }
    }
    if let Ok(ws) = Workspace::discover(root) {
        return match ws.host_role {
            HostRole::Worker => "worker".to_string(),
            HostRole::Coordinator => "coordinator".to_string(),
        };
    }
    // Standalone fallback: inspect default cuteafd state dir's `host.toml` read-only if present.
    if let Ok(home) = std::env::var("HOME") {
        let candidate = Path::new(&home).join("Developer/cuteafd/peerswarm.state");
        if let Ok(Some((role, _))) = crate::config::host_local_role_from_state_dir(&candidate) {
            return match role {
                HostRole::Worker => "worker".to_string(),
                HostRole::Coordinator => "coordinator".to_string(),
            };
        }
    }
    "worker".to_string()
}

/// Build the local binary's read-only compatibility info payload (zero DB access).
pub fn local_worker_compat_info(root: Option<&Path>) -> WorkerCompatInfo {
    WorkerCompatInfo {
        remote_protocol_version: REMOTE_PROTOCOL_VERSION,
        features: WORKER_COMPAT_FEATURES
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
        arch: std::env::consts::ARCH.to_string(),
        host_role: detect_local_host_role_readonly(root),
        pkg_version: env!("CARGO_PKG_VERSION").to_string(),
        git_sha: compile_time_git_sha().to_string(),
    }
}

/// Execute `peerswarm worker-compat` (100% read-only; never opens or creates `peerswarm.db`).
pub fn run_worker_compat_cli(
    root: Option<&Path>,
    verify_protocol: Option<u32>,
    require_features: &[String],
) -> Result<i32> {
    let info = local_worker_compat_info(root);
    println!("{}", serde_json::to_string(&info)?);

    if verify_protocol.is_some() || !require_features.is_empty() {
        let expected_proto = verify_protocol.unwrap_or(REMOTE_PROTOCOL_VERSION);
        let req_refs: Vec<&str> = require_features.iter().map(String::as_str).collect();
        if let Err(err) = validate_worker_compat_info("local-worker", &info, expected_proto, &req_refs)
        {
            eprintln!("[peerswarm-worker-compat] {err:#}");
            return Ok(EXIT_WORKER_COMPAT_MISMATCH);
        }
    }

    Ok(0)
}

/// Validate a parsed `WorkerCompatInfo` against expected protocol version and required features.
/// Deliberately ignores `git_sha` and allows cross-arch (`x86_64` <-> `aarch64`) pairings!
pub fn validate_worker_compat_info(
    host: &str,
    info: &WorkerCompatInfo,
    expected_protocol: u32,
    required_features: &[&str],
) -> Result<()> {
    if info.remote_protocol_version != expected_protocol {
        bail!(
            "worker compatibility check failed for host '{host}': remote_protocol_version mismatch \
             (expected {}, got {}; worker pkg={} git_sha={} arch={}). \
             Update the `peerswarm` worker binary on '{host}' to match protocol v{expected_protocol} before dispatching remote jobs.",
            expected_protocol,
            info.remote_protocol_version,
            info.pkg_version,
            info.git_sha,
            info.arch
        );
    }
    if !matches!(info.host_role.as_str(), "worker" | "coordinator") {
        bail!(
            "worker compatibility check failed for host '{host}': invalid host_role {:?} \
             (expected \"worker\" or \"coordinator\"). Update the `peerswarm` worker binary on '{host}'.",
            info.host_role
        );
    }
    if info.arch.trim().is_empty() {
        bail!(
            "worker compatibility check failed for host '{host}': worker reported empty arch. \
             Update the `peerswarm` worker binary on '{host}'."
        );
    }
    let missing: Vec<&str> = required_features
        .iter()
        .copied()
        .filter(|req| !info.features.iter().any(|f| f == req))
        .collect();
    if !missing.is_empty() {
        bail!(
            "worker compatibility check failed for host '{host}': missing required feature(s) [{}] \
             (worker reports features={:?}, protocol=v{}, pkg={}, git_sha={}, arch={}). \
             Update the `peerswarm` worker binary on '{host}' before dispatching remote jobs.",
            missing.join(", "),
            info.features,
            info.remote_protocol_version,
            info.pkg_version,
            info.git_sha,
            info.arch
        );
    }
    Ok(())
}

/// Strictly parse and validate raw stdout JSON from a remote `worker-compat` invocation.
pub fn parse_and_validate_worker_compat_reply(
    host: &str,
    stdout: &str,
    expected_protocol: u32,
    required_features: &[&str],
) -> Result<WorkerCompatInfo> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        bail!(
            "worker compatibility check failed for host '{host}': empty reply from `peerswarm worker-compat` \
             (expected JSON with remote_protocol_version={expected_protocol}). \
             Update the `peerswarm` worker binary on '{host}'."
        );
    }
    if trimmed.len() > WORKER_COMPAT_MAX_OUTPUT_BYTES {
        bail!(
            "worker compatibility check failed for host '{host}': oversized reply ({} bytes > {} byte limit).",
            trimmed.len(),
            WORKER_COMPAT_MAX_OUTPUT_BYTES
        );
    }
    let info: WorkerCompatInfo = serde_json::from_str(trimmed).with_context(|| {
        let snippet: String = trimmed.chars().take(160).collect();
        format!(
            "worker compatibility check failed for host '{host}': invalid JSON reply from `peerswarm worker-compat` \
             (expected protocol v{expected_protocol}, got {snippet:?}). \
             Update the `peerswarm` worker binary on '{host}'."
        )
    })?;
    validate_worker_compat_info(host, &info, expected_protocol, required_features)?;
    Ok(info)
}

/// Look up any explicitly configured `peerswarm_bin` for `host` in `[[remote_hosts]]`.
pub fn configured_remote_peerswarm_bin(ws: &Workspace, host: &str) -> Option<String> {
    ws.config
        .remote_hosts
        .iter()
        .find(|rh| rh.host.eq_ignore_ascii_case(host))
        .and_then(|rh| rh.peerswarm_bin.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Build a POSIX-safe bash snippet that resolves `_ps_bin` to the exact remote `peerswarm` worker
/// executable (configured path first, otherwise `PATH` -> `$HOME/.local/bin/peerswarm` -> project release binary).
pub fn build_remote_peerswarm_resolve_snippet(ws: &Workspace, host: &str) -> String {
    if let Some(explicit) = configured_remote_peerswarm_bin(ws, host) {
        let eq = shell_quote(&explicit);
        return format!(
            "_ps_bin={eq}; \
             if [ ! -x \"$_ps_bin\" ]; then \
               printf 'configured peerswarm worker binary %s is missing or not executable on %s\\n' {eq} \"$(hostname 2>/dev/null || echo unknown)\" >&2; \
               exit 127; \
             fi"
        );
    }
    let proj_name = ws.config.project.name.trim();
    let proj_check = if !proj_name.is_empty() && proj_name != "cuteafd" {
        let pq = shell_quote(proj_name);
        format!(
            "elif [ -x \"$HOME/Developer/\"{pq}\"/peerswarm/target/release/peerswarm\" ]; then \
               _ps_bin=\"$HOME/Developer/\"{pq}\"/peerswarm/target/release/peerswarm\"; "
        )
    } else {
        String::new()
    };
    format!(
        "_ps_bin=\"\"; \
         if [ -n \"${{PEERSWARM_REMOTE_BIN:-}}\" ] && [ -x \"${{PEERSWARM_REMOTE_BIN:-}}\" ]; then \
           _ps_bin=\"$PEERSWARM_REMOTE_BIN\"; \
         elif command -v peerswarm >/dev/null 2>&1; then \
           _ps_bin=\"$(command -v peerswarm)\"; \
         elif [ -x \"$HOME/.local/bin/peerswarm\" ]; then \
           _ps_bin=\"$HOME/.local/bin/peerswarm\"; \
         {proj_check}\
         elif [ -x \"$HOME/Developer/cuteafd/peerswarm/target/release/peerswarm\" ]; then \
           _ps_bin=\"$HOME/Developer/cuteafd/peerswarm/target/release/peerswarm\"; \
         fi; \
         if [ -z \"$_ps_bin\" ]; then \
           printf 'peerswarm worker binary not found on %s (install or update peerswarm on the worker host)\\n' \"$(hostname 2>/dev/null || echo unknown)\" >&2; \
           exit 127; \
         fi"
    )
}

/// Build the remote SSH script for the coordinator's non-cached `worker-compat` pre-check.
pub fn build_remote_compat_probe_script(ws: &Workspace, host: &str) -> String {
    let resolve = build_remote_peerswarm_resolve_snippet(ws, host);
    format!("# PEERSWARM_WORKER_COMPAT_PROBE\n{resolve}; exec \"$_ps_bin\" worker-compat")
}

/// Build the worker-side startup compatibility self-check executed inside the launched remote unit
/// immediately BEFORE running the user's job payload (guards against a binary swap between the
/// coordinator pre-check and remote unit startup — Council #36 `#2137`/`#2138`).
pub fn build_worker_startup_compat_check_snippet(ws: &Workspace, host: &str) -> String {
    let resolve = build_remote_peerswarm_resolve_snippet(ws, host);
    let mut feat_args = String::new();
    for feat in REQUIRED_WORKER_FEATURES {
        feat_args.push_str(" --require-feature ");
        feat_args.push_str(&shell_quote(feat));
    }
    format!(
        "{{ {resolve}; \"$_ps_bin\" worker-compat --verify-protocol {proto}{feat_args} >/dev/null; }}",
        resolve = resolve,
        proto = REMOTE_PROTOCOL_VERSION,
        feat_args = feat_args,
    )
}

struct BoundedStreamResult {
    bytes: Vec<u8>,
    exceeded: bool,
}

fn spawn_bounded_reader<R: Read + Send + 'static>(
    mut reader: R,
    limit: usize,
) -> std::thread::JoinHandle<BoundedStreamResult> {
    std::thread::spawn(move || {
        let mut out = Vec::new();
        let mut buf = [0u8; 1024];
        let mut exceeded = false;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let remaining = limit.saturating_sub(out.len());
                    if n > remaining {
                        out.extend_from_slice(&buf[..remaining]);
                        exceeded = true;
                        break;
                    }
                    out.extend_from_slice(&buf[..n]);
                }
                Err(_) => break,
            }
        }
        BoundedStreamResult {
            bytes: out,
            exceeded,
        }
    })
}

/// Probe a remote worker over SSH (`peerswarm worker-compat`) with strict timeout and output-size
/// bounds, NEVER cached, failing closed on missing binary, older worker without `worker-compat`,
/// unreachable host, oversized output, invalid JSON, protocol mismatch, or missing required feature.
pub fn probe_remote_worker_compat(
    ws: &Workspace,
    host: &str,
    timeout: Duration,
) -> Result<WorkerCompatInfo> {
    let script = build_remote_compat_probe_script(ws, host);
    let connect_timeout = timeout.as_secs().clamp(1, 10).to_string();
    let mut child = Command::new("ssh")
        .args([
            "-n",
            "-o",
            "BatchMode=yes",
            "-o",
            &format!("ConnectTimeout={connect_timeout}"),
            host,
            &script,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| {
            format!("worker compatibility check failed for host '{host}': failed spawning ssh")
        })?;

    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("failed capturing ssh stdout for worker-compat probe"))?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| anyhow!("failed capturing ssh stderr for worker-compat probe"))?;

    let stdout_handle = spawn_bounded_reader(stdout_pipe, WORKER_COMPAT_MAX_OUTPUT_BYTES);
    let stderr_handle = spawn_bounded_reader(stderr_pipe, WORKER_COMPAT_MAX_OUTPUT_BYTES);

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err).with_context(|| {
                    format!("worker compatibility check failed waiting on ssh for host '{host}'")
                });
            }
        }
    };

    let out_res = stdout_handle.join().unwrap_or(BoundedStreamResult {
        bytes: Vec::new(),
        exceeded: false,
    });
    let err_res = stderr_handle.join().unwrap_or(BoundedStreamResult {
        bytes: Vec::new(),
        exceeded: false,
    });

    if out_res.exceeded || err_res.exceeded {
        bail!(
            "worker compatibility check failed for host '{host}': oversized reply (> {} bytes) from `peerswarm worker-compat`. \
             Verify the worker binary and SSH startup output on '{host}'.",
            WORKER_COMPAT_MAX_OUTPUT_BYTES
        );
    }

    let Some(st) = status else {
        bail!(
            "worker compatibility check failed for host '{host}': timed out after {}s waiting for `peerswarm worker-compat` over SSH (host may be offline or unreachable).",
            timeout.as_secs()
        );
    };

    let stdout_str = String::from_utf8_lossy(&out_res.bytes);
    let stderr_str = String::from_utf8_lossy(&err_res.bytes);
    let stderr_trim = stderr_str.trim();

    if !st.success() {
        let code_str = st
            .code()
            .map(|c| c.to_string())
            .unwrap_or_else(|| "signal".to_string());
        let hint = if st.code() == Some(255) {
            format!("SSH transport failed (host '{host}' unreachable/offline or auth refused).")
        } else if st.code() == Some(127) {
            format!("`peerswarm` worker binary not found on '{host}'. Install or update `peerswarm` on '{host}'.")
        } else {
            format!(
                "Worker binary on '{host}' may be older and missing `peerswarm worker-compat` \
                 (expected remote_protocol_version={REMOTE_PROTOCOL_VERSION}). Update `peerswarm` on '{host}' first."
            )
        };
        let detail = if stderr_trim.is_empty() {
            String::new()
        } else {
            format!(" stderr={stderr_trim:?}")
        };
        bail!(
            "worker compatibility check failed for host '{host}' (exit {code_str}): {hint}{detail}"
        );
    }

    parse_and_validate_worker_compat_reply(
        host,
        &stdout_str,
        REMOTE_PROTOCOL_VERSION,
        REQUIRED_WORKER_FEATURES,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_worker_compat_validation_cross_arch_protocol_features_and_errors() {
        // 1. Compatible cross-arch worker with different git_sha -> PASS!
        let cross_arch = r#"{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1","extra_future_feat"],"arch":"aarch64","host_role":"worker","pkg_version":"0.1.0","git_sha":"abcdef123456"}"#;
        let info = parse_and_validate_worker_compat_reply(
            "spark-arm",
            cross_arch,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap();
        assert_eq!(info.arch, "aarch64");
        assert_eq!(info.host_role, "worker");

        // 2. Protocol version mismatch -> FAIL CLOSED with host + expected vs actual!
        let bad_proto = r#"{"remote_protocol_version":2,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","host_role":"worker","pkg_version":"0.2.0","git_sha":"deadbeef"}"#;
        let err_proto = parse_and_validate_worker_compat_reply(
            "maxq",
            bad_proto,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(err_proto.contains("maxq") && err_proto.contains("expected 1, got 2"));

        // 3. Missing required feature -> FAIL CLOSED naming missing feature!
        let missing_feat = r#"{"remote_protocol_version":1,"features":["remote_unit_v1"],"arch":"x86_64","host_role":"worker","pkg_version":"0.1.0","git_sha":"111111"}"#;
        let err_feat = parse_and_validate_worker_compat_reply(
            "maxq",
            missing_feat,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(err_feat.contains("worker_startup_verify_v1") && err_feat.contains("maxq"));

        // 4. Invalid host_role -> FAIL CLOSED!
        let bad_role = r#"{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","host_role":"bogus","pkg_version":"0.1.0","git_sha":"111111"}"#;
        assert!(parse_and_validate_worker_compat_reply(
            "maxq",
            bad_role,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .is_err());

        // 5. Malformed JSON & empty & oversized -> FAIL CLOSED!
        assert!(parse_and_validate_worker_compat_reply(
            "maxq",
            "not json at all",
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .is_err());
        assert!(parse_and_validate_worker_compat_reply(
            "maxq",
            "",
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .is_err());
        let huge = "x".repeat(WORKER_COMPAT_MAX_OUTPUT_BYTES + 64);
        assert!(parse_and_validate_worker_compat_reply(
            "maxq",
            &huge,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string()
        .contains("oversized"));
    }
}
