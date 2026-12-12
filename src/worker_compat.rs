//! Coordinator-to-worker version and protocol compatibility checks (Council #36 Pre-B1).
//!
//! ## Versioning & Feature Negotiation Contract
//! - **`REMOTE_PROTOCOL_VERSION` (u32):** Bump ONLY on a breaking change to the coordinator-to-worker
//!   wire contract — e.g., incompatible changes to remote unit wrapper semantics, claim/fence lock
//!   layout, exit-file publication, `--sync` bundle protocol, or `worker-compat` CLI/JSON schema.
//!   Before ANY future breaking bump (`v1 -> v2`), the coordinator MUST first ship a reviewed
//!   overlapping version range supporting both `v1` and `v2`; exact matching applies only within v1.
//! - **`WORKER_COMPAT_FEATURES` / `REQUIRED_WORKER_FEATURES`:** Add a new feature string for additive
//!   capabilities negotiated independently without breaking compatible minor-commit or cross-arch builds.
//! - **`git_sha`:** Build info ONLY (may be `"unknown"` in source-archive builds) — NEVER used for
//!   compatibility or deploy proof (use verified source + binary SHA-256 instead). Cross-arch pairings
//!   (e.g. `x86_64` coordinator -> `aarch64` worker) are explicitly accepted.
//!
//! ## Per-Host Policy & Safe v1 Rollout Order
//! - Each `[[remote_hosts]]` entry has `worker_compat = "required"` (the default, including for any
//!   unlisted host or host alias) or explicit `"legacy"` (exact host name only, e.g. `kakapo` and
//!   `cassowary` until their own approved worker cutover).
//! - For this compatible v1 rollout (where older coordinators do not check and older workers lack
//!   `worker-compat`), deploy `maxq` FIRST (verify `worker-compat` via SSH + login shell), then deploy
//!   `raptor` SECOND. Rollback order is `raptor` FIRST (leaving compatible new `maxq` in place).
//! - Path resolution (not inode pinning): each check resolves `peerswarm` by configured `peerswarm_bin`
//!   or `PATH` -> `$HOME/.local/bin/peerswarm` -> release target; payload commands invoking plain
//!   `peerswarm` resolve via `PATH`, and a swap AFTER the unit startup check is out of scope.

use crate::config::{WorkerCompatPolicy, Workspace};
use crate::jobs::{run_ssh_bounded_strict_capped, BoundedSshOutcome};
use crate::tmux::shell_quote;
use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};
use std::sync::atomic::AtomicI32;
use std::time::{Duration, Instant};

/// Breaking wire-protocol version between coordinator and remote worker binaries.
pub const REMOTE_PROTOCOL_VERSION: u32 = 1;

/// Capabilities implemented by this binary when acting as a remote worker.
pub const WORKER_COMPAT_FEATURES: &[&str] = &[
    "remote_unit_v1",
    "worker_startup_verify_v1",
    // Optional seeding preflight (#670), independent of remote job dispatch.
    "gc_placement_freeze_v1",
];

/// Capabilities required by this coordinator before dispatching any remote durable job.
pub const REQUIRED_WORKER_FEATURES: &[&str] = &["remote_unit_v1", "worker_startup_verify_v1"];

/// Bounded timeout for the coordinator's SSH `worker-compat` pre-check (C1 & C2).
pub const WORKER_COMPAT_PROBE_TIMEOUT_SECS: u64 = 10;

/// Remote worker-side hard timeout (`timeout -k 1 5`) inside C1/C2 SSH probes so a hanging
/// worker binary terminates cleanly (`5s + 1s = 6s < 10s` local probe deadline) and remote exit
/// `124` diagnostics remain reachable even on a slow connect (Review #283 NIT 3, Review #345 Nit 3).
pub const WORKER_COMPAT_REMOTE_TIMEOUT_SECS: u64 = 5;

/// Bounded timeout for the worker-side startup compatibility self-check inside the remote unit (U).
pub const WORKER_COMPAT_STARTUP_TIMEOUT_SECS: u64 = 10;

/// Maximum allowed stdout/stderr size (bytes) read from the remote `worker-compat` probe.
/// Oversized replies (> 8 KiB) fail closed immediately to protect coordinator memory and parsers.
pub const WORKER_COMPAT_MAX_OUTPUT_BYTES: usize = 8192;

/// Maximum allowed stdout size (bytes) captured from the unit's `--verify-line` self-check.
pub const WORKER_COMPAT_VERIFY_LINE_MAX_BYTES: usize = 512;

/// Exit code emitted by `peerswarm worker-compat --verify-protocol ...` and unit startup check failures.
pub const EXIT_WORKER_COMPAT_MISMATCH: i32 = 78;

/// Env var exported into `remote_supervised` runner scripts to record the enqueue-time compat policy
/// without adding CLI flags to `_remote-exec` (preserving seamless rollback to older coordinators).
pub const ENV_ENQUEUE_WORKER_COMPAT: &str = "PEERSWARM_ENQUEUE_WORKER_COMPAT";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerCompatInfo {
    pub remote_protocol_version: u32,
    pub features: Vec<String>,
    pub arch: String,
    pub pkg_version: String,
    /// Build info only (may be `"unknown"`). Never used for compatibility or deploy proof.
    pub git_sha: String,
}

#[derive(Debug)]
pub enum WorkerCompatProbeError {
    Interrupted(i32),
    Failed(anyhow::Error),
}

impl WorkerCompatProbeError {
    pub fn into_anyhow(self) -> anyhow::Error {
        match self {
            WorkerCompatProbeError::Interrupted(sig) => {
                anyhow!("worker compatibility check interrupted by signal {sig}")
            }
            WorkerCompatProbeError::Failed(err) => err,
        }
    }
}

fn compile_time_git_sha() -> &'static str {
    option_env!("PEERSWARM_GIT_SHA").unwrap_or("unknown")
}

/// Sanitize untrusted worker/SSH text before printing to terminal or job logs:
/// escapes all control characters and clamps length so remote output cannot spoof or flood logs.
pub fn sanitize_for_error(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut count = 0usize;
    let mut truncated = false;
    for ch in raw.chars() {
        if count >= max_chars {
            truncated = true;
            break;
        }
        if ch.is_control() {
            for esc in ch.escape_default() {
                out.push(esc);
            }
        } else {
            out.push(ch);
        }
        count += 1;
    }
    if truncated {
        out.push_str("...(truncated)");
    }
    out
}

/// Redact secrets and escape control characters on remote stderr before surfacing it in errors.
pub fn sanitize_stderr_for_error(ws: &Workspace, raw: &str, max_chars: usize) -> String {
    let redacted = crate::sessions::redact_secrets_for_workspace(ws, raw.trim());
    sanitize_for_error(&redacted, max_chars)
}

/// Build the local binary's read-only compatibility info payload using compile-time constants ONLY.
/// Performs ZERO workspace discovery, ZERO config/file reads, ZERO `git` calls, ZERO env reads,
/// and ZERO database access (Review #267 I6).
pub fn local_worker_compat_info() -> WorkerCompatInfo {
    WorkerCompatInfo {
        remote_protocol_version: REMOTE_PROTOCOL_VERSION,
        features: WORKER_COMPAT_FEATURES
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
        arch: std::env::consts::ARCH.to_string(),
        pkg_version: env!("CARGO_PKG_VERSION").to_string(),
        git_sha: compile_time_git_sha().to_string(),
    }
}

/// Compute the exact single-line positive verification token expected from
/// `peerswarm worker-compat --verify-protocol <P> [--require-feature <F>...] --verify-line`.
/// An empty executable file or silent script cannot produce this line by accident (Review #267 I2).
pub fn expected_verify_ok_line(expected_protocol: u32, required_features: &[&str]) -> String {
    let mut feats: Vec<&str> = required_features.to_vec();
    feats.sort_unstable();
    feats.dedup();
    format!(
        "PEERSWARM_WORKER_COMPAT_OK v{expected_protocol} {}",
        feats.join(",")
    )
}

/// Execute `peerswarm worker-compat` (100% pure compile-time report; never runs workspace discovery,
/// never reads config/HOME, never invokes `git`, never opens or creates `peerswarm.db`).
pub fn run_worker_compat_cli(
    verify_protocol: Option<u32>,
    require_features: &[String],
    verify_line: bool,
) -> Result<i32> {
    let info = local_worker_compat_info();

    if verify_line {
        let expected_proto = verify_protocol.unwrap_or(REMOTE_PROTOCOL_VERSION);
        let req_refs: Vec<&str> = require_features.iter().map(String::as_str).collect();
        if let Err(err) =
            validate_worker_compat_info("local-worker", &info, expected_proto, &req_refs)
        {
            eprintln!("[peerswarm-worker-compat] {err:#}");
            return Ok(EXIT_WORKER_COMPAT_MISMATCH);
        }
        println!("{}", expected_verify_ok_line(expected_proto, &req_refs));
        return Ok(0);
    }

    println!("{}", serde_json::to_string(&info)?);

    if verify_protocol.is_some() || !require_features.is_empty() {
        let expected_proto = verify_protocol.unwrap_or(REMOTE_PROTOCOL_VERSION);
        let req_refs: Vec<&str> = require_features.iter().map(String::as_str).collect();
        if let Err(err) =
            validate_worker_compat_info("local-worker", &info, expected_proto, &req_refs)
        {
            eprintln!("[peerswarm-worker-compat] {err:#}");
            return Ok(EXIT_WORKER_COMPAT_MISMATCH);
        }
    }

    Ok(0)
}

/// Validate a parsed `WorkerCompatInfo` against expected protocol version and required features.
/// Deliberately ignores `git_sha` and allows cross-arch (`x86_64` <-> `aarch64`) pairings!
/// Sanitizes untrusted worker fields before formatting errors (NIT 6) and reports mismatch direction
/// accurately (I5).
pub fn validate_worker_compat_info(
    host: &str,
    info: &WorkerCompatInfo,
    expected_protocol: u32,
    required_features: &[&str],
) -> Result<()> {
    let safe_pkg = sanitize_for_error(&info.pkg_version, 64);
    let safe_sha = sanitize_for_error(&info.git_sha, 64);
    let safe_arch = sanitize_for_error(&info.arch, 64);

    if info.remote_protocol_version != expected_protocol {
        let guidance = if info.remote_protocol_version < expected_protocol {
            format!(
                "Worker on '{host}' is older (v{} < coordinator v{expected_protocol}). \
                 Update the `peerswarm` worker binary on '{host}' before dispatching remote jobs.",
                info.remote_protocol_version
            )
        } else {
            format!(
                "Worker on '{host}' is newer (v{} > coordinator v{expected_protocol}). \
                 Do NOT downgrade the worker blindly; update the coordinator (with overlapping protocol support before breaking bumps) or verify the rollout order.",
                info.remote_protocol_version
            )
        };
        bail!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
             remote_protocol_version mismatch (expected {expected_protocol}, got {}; \
             worker pkg={safe_pkg:?} git_sha={safe_sha:?} arch={safe_arch:?}). {guidance}",
            info.remote_protocol_version,
        );
    }
    if info.arch.trim().is_empty() {
        bail!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
             worker reported empty arch. Verify the `peerswarm` worker binary on '{host}'."
        );
    }
    let missing: Vec<&str> = required_features
        .iter()
        .copied()
        .filter(|req| !info.features.iter().any(|f| f == req))
        .collect();
    if !missing.is_empty() {
        let safe_feats: Vec<String> = info
            .features
            .iter()
            .take(16)
            .map(|f| sanitize_for_error(f, 64))
            .collect();
        bail!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
             missing required feature(s) [{}] (worker reports features={safe_feats:?}, \
             protocol=v{}, pkg={safe_pkg:?}, git_sha={safe_sha:?}, arch={safe_arch:?}). \
             Update the `peerswarm` worker binary on '{host}' before dispatching remote jobs.",
            missing.join(", "),
            info.remote_protocol_version,
        );
    }
    Ok(())
}

/// Strictly parse and validate raw stdout JSON from a remote `worker-compat` invocation.
/// Redacts secrets and clamps error length (including `serde_json` parser details) into a single
/// safe error message with no raw unredacted inner cause chain (Review #283 NIT 7).
pub fn parse_and_validate_worker_compat_reply(
    host: &str,
    stdout: &str,
    expected_protocol: u32,
    required_features: &[&str],
) -> Result<WorkerCompatInfo> {
    parse_and_validate_worker_compat_reply_impl(
        None,
        host,
        stdout,
        expected_protocol,
        required_features,
    )
}

/// Workspace-aware variant that also redacts workspace-configured secrets before returning any
/// parser or validation error (Review #283 NIT 7).
pub fn parse_and_validate_worker_compat_reply_for_workspace(
    ws: &Workspace,
    host: &str,
    stdout: &str,
    expected_protocol: u32,
    required_features: &[&str],
) -> Result<WorkerCompatInfo> {
    parse_and_validate_worker_compat_reply_impl(
        Some(ws),
        host,
        stdout,
        expected_protocol,
        required_features,
    )
}

fn sanitize_reply_text(ws: Option<&Workspace>, raw: &str, max_chars: usize) -> String {
    match ws {
        Some(w) => sanitize_stderr_for_error(w, raw, max_chars),
        None => {
            let redacted = crate::sessions::redact_secrets(raw.trim(), None);
            sanitize_for_error(&redacted, max_chars)
        }
    }
}

fn parse_and_validate_worker_compat_reply_impl(
    ws: Option<&Workspace>,
    host: &str,
    stdout: &str,
    expected_protocol: u32,
    required_features: &[&str],
) -> Result<WorkerCompatInfo> {
    if stdout.len() > WORKER_COMPAT_MAX_OUTPUT_BYTES {
        bail!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
             oversized reply ({} bytes > {} byte limit).",
            stdout.len(),
            WORKER_COMPAT_MAX_OUTPUT_BYTES
        );
    }
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        bail!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
             empty reply from `peerswarm worker-compat` (expected JSON with remote_protocol_version={expected_protocol}). \
             Verify the `peerswarm` worker binary on '{host}'."
        );
    }
    let info: WorkerCompatInfo = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(parse_err) => {
            let snippet = sanitize_reply_text(ws, trimmed, 160);
            let parse_detail = sanitize_reply_text(ws, &parse_err.to_string(), 160);
            let extra_hint = if trimmed.contains('{') && trimmed.contains('}') {
                " Extra SSH login banner or shell rc output on stdout blocks compatibility checks safely; \
                  silence non-interactive shell stdout (e.g. ~/.bashrc / ~/.profile / MOTD) on the remote host."
            } else {
                " Check for SSH login banners on stdout or an outdated/corrupt `peerswarm` binary on the remote host."
            };
            bail!(
                "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
                 invalid JSON reply from `peerswarm worker-compat` (expected protocol v{expected_protocol}, \
                 parse={parse_detail:?}, got={snippet:?}).{extra_hint}"
            );
        }
    };
    validate_worker_compat_info(host, &info, expected_protocol, required_features)?;
    Ok(info)
}

/// Resolve the configured `worker_compat` policy for `host` using **exact** `[[remote_hosts]]` host
/// name matching (NEVER case-insensitive, NEVER telemetry/SSH aliases).
/// Defaults to `WorkerCompatPolicy::Required` for any unlisted host or alias (Review #267 I1).
pub fn remote_worker_compat_policy(ws: &Workspace, host: &str) -> WorkerCompatPolicy {
    ws.config
        .remote_hosts
        .iter()
        .find(|rh| rh.host == host)
        .map(|rh| rh.worker_compat)
        .unwrap_or(WorkerCompatPolicy::Required)
}

/// Parse the enqueue-time `PEERSWARM_ENQUEUE_WORKER_COMPAT` env value for a queued job.
/// - Absent/empty -> `None` (pre-upgrade queued job; falls back to live config policy).
/// - `"legacy"` -> `Some(Legacy)`.
/// - `"required"` or any unrecognized/corrupt value -> `Some(Required)` (fail closed!).
pub fn parse_enqueue_worker_compat_env(raw: Option<&str>) -> Option<WorkerCompatPolicy> {
    let val = raw.map(str::trim).filter(|s| !s.is_empty())?;
    match val {
        "legacy" => Some(WorkerCompatPolicy::Legacy),
        _ => Some(WorkerCompatPolicy::Required),
    }
}

/// Resolve the effective C2 policy for a queued job given its optional enqueue-time policy and the
/// current live config policy.
///
/// Monotonicity invariant (Review #267 I1):
/// - A job queued before the upgrade (`enqueue = None`) follows `live_config`.
/// - A job queued with `Required` NEVER downgrades to `Legacy` even if config is later relaxed.
/// - A job queued with `Legacy` upgrades to `Required` immediately if config is later tightened.
pub fn resolve_queued_worker_compat_policy(
    enqueue: Option<WorkerCompatPolicy>,
    live_config: WorkerCompatPolicy,
) -> WorkerCompatPolicy {
    match (enqueue, live_config) {
        (Some(WorkerCompatPolicy::Required), _) => WorkerCompatPolicy::Required,
        (_, WorkerCompatPolicy::Required) => WorkerCompatPolicy::Required,
        (None | Some(WorkerCompatPolicy::Legacy), WorkerCompatPolicy::Legacy) => {
            WorkerCompatPolicy::Legacy
        }
    }
}

/// Look up any explicitly configured `peerswarm_bin` for `host` in `[[remote_hosts]]` by **exact**
/// host name match (consistent with `remote_repo` and `worker_compat`; aliases do NOT inherit).
pub fn configured_remote_peerswarm_bin(ws: &Workspace, host: &str) -> Option<String> {
    ws.config
        .remote_hosts
        .iter()
        .find(|rh| rh.host == host)
        .and_then(|rh| rh.peerswarm_bin.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Convert a validated `peerswarm_bin` path (`/abs/...` or `~/rel/...`) into a POSIX-safe shell
/// expression that expands `~/` consistently via `"$HOME/"` in both SSH probes and unit startup.
/// Rejects relative paths and control characters (Review #267 NIT 2).
pub fn remote_peerswarm_bin_shell_expr(bin: &str) -> Result<String> {
    let trimmed = bin.trim();
    if trimmed.is_empty() || trimmed != bin || trimmed.chars().any(|c| c.is_control()) {
        bail!("invalid peerswarm_bin {bin:?}: must be non-empty without whitespace padding or control characters");
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        if rest.is_empty() {
            bail!("invalid peerswarm_bin {bin:?}: path after '~/' cannot be empty");
        }
        return Ok(format!("\"$HOME/\"{}", shell_quote(rest)));
    }
    if trimmed.starts_with('/') {
        return Ok(shell_quote(trimmed));
    }
    bail!("invalid peerswarm_bin {bin:?}: relative paths are rejected (must start with '/' or '~/')");
}

/// Build a POSIX-safe bash snippet that resolves `_ps_bin` to the remote `peerswarm` worker
/// executable (configured `peerswarm_bin` with no fallback, otherwise `PATH` -> `$HOME/.local/bin/peerswarm`
/// -> project release binary). No `PEERSWARM_REMOTE_BIN` env override (Review #267 NIT 2).
pub fn build_remote_peerswarm_resolve_snippet(ws: &Workspace, host: &str) -> String {
    if let Some(explicit) = configured_remote_peerswarm_bin(ws, host) {
        if let Ok(expr) = remote_peerswarm_bin_shell_expr(&explicit) {
            let disp_q = shell_quote(&explicit);
            return format!(
                "_ps_bin={expr}; \
                 if [ ! -x \"$_ps_bin\" ]; then \
                   printf '[peerswarm-worker-compat] ERROR: configured peerswarm worker binary %s (resolved %s) is missing or not executable on %s\\n' {disp_q} \"$_ps_bin\" \"$(hostname 2>/dev/null || echo unknown)\" >&2; \
                   exit 127; \
                 fi"
            );
        }
        // Defensively fail closed even if someone mutated `Config` in-memory without `validate_config`.
        let disp_q = shell_quote(&explicit);
        return format!(
            "printf '[peerswarm-worker-compat] ERROR: invalid configured peerswarm_bin %s (must start with / or ~/)\\n' {disp_q} >&2; exit 127"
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
         if command -v peerswarm >/dev/null 2>&1; then \
           _ps_bin=\"$(command -v peerswarm)\"; \
         elif [ -x \"$HOME/.local/bin/peerswarm\" ]; then \
           _ps_bin=\"$HOME/.local/bin/peerswarm\"; \
         {proj_check}\
         elif [ -x \"$HOME/Developer/cuteafd/peerswarm/target/release/peerswarm\" ]; then \
           _ps_bin=\"$HOME/Developer/cuteafd/peerswarm/target/release/peerswarm\"; \
         fi; \
         if [ -z \"$_ps_bin\" ]; then \
           printf '[peerswarm-worker-compat] ERROR: peerswarm worker binary not found on %s (checked PATH, ~/.local/bin/peerswarm, and release target)\\n' \"$(hostname 2>/dev/null || echo unknown)\" >&2; \
           exit 127; \
         fi"
    )
}

/// Build the remote SSH script for the coordinator's non-cached `worker-compat` pre-check (C1 & C2).
/// Wraps the remote worker invocation in `timeout -k 1 5` (failing closed with exit 78 if `timeout`
/// is missing) so a hung remote `peerswarm` is killed well before the 10s local probe deadline
/// (Review #283 NIT 3, Review #345 Nit 3).
pub fn build_remote_compat_probe_script(ws: &Workspace, host: &str) -> String {
    let resolve = build_remote_peerswarm_resolve_snippet(ws, host);
    let host_q = shell_quote(host);
    format!(
        "# PEERSWARM_WORKER_COMPAT_PROBE\n\
         if ! command -v timeout >/dev/null 2>&1; then \
           printf '[peerswarm-worker-compat] ERROR: required timeout utility missing on %s\\n' {host_q} >&2; \
           exit {mismatch_rc}; \
         fi; \
         {resolve}; \
         exec timeout -k 1 {remote_timeout} \"$_ps_bin\" worker-compat",
        host_q = host_q,
        mismatch_rc = EXIT_WORKER_COMPAT_MISMATCH,
        resolve = resolve,
        remote_timeout = WORKER_COMPAT_REMOTE_TIMEOUT_SECS,
    )
}

/// Build the worker-side startup compatibility self-check executed inside the launched remote unit
/// immediately BEFORE running the user's job payload (Review #267 I2/I3 & Review #283 NIT 2).
///
/// Fails closed unless ALL of the following hold within a hard wall-clock ceiling (`timeout_secs`):
/// 1. `timeout` is available and `_ps_bin` resolves to an executable file (else exit 127/78).
/// 2. The checked binary runs in an isolated process group (`set -m`) with stdout/stderr redirected
///    to private bounded FIFOs (`head -c 513`), NEVER inheriting the unit's `tee` log pipe (`</dev/null >/dev/null 2>&1`).
/// 3. Immediately after the worker binary exits (or on timeout/signal trap), its entire process
///    group is killed (`SIGTERM` -> 50ms -> `SIGKILL`), AND an outer `timeout -k 2 <timeout_secs>`
///    hard-caps the entire check + readers so even a session-detached child (`setsid sleep 60 >&2 &`)
///    holding stdout or stderr open cannot delay refusal, exit-file publication, or lease release.
/// 4. Captured stdout (bounded to `VERIFY_LINE_MAX_BYTES + 1` bytes with NUL bytes neutralized)
///    equals the EXACT positive verification token followed by a single newline and nothing else.
pub fn build_worker_startup_compat_check_snippet(ws: &Workspace, host: &str) -> String {
    build_worker_startup_compat_check_snippet_with_timeout(
        ws,
        host,
        WORKER_COMPAT_STARTUP_TIMEOUT_SECS,
    )
}

pub(crate) fn build_worker_startup_compat_check_snippet_with_timeout(
    ws: &Workspace,
    host: &str,
    timeout_secs: u64,
) -> String {
    let resolve = build_remote_peerswarm_resolve_snippet(ws, host);
    let mut feat_args = String::new();
    for feat in REQUIRED_WORKER_FEATURES {
        feat_args.push_str(" --require-feature ");
        feat_args.push_str(&shell_quote(feat));
    }
    let expected_line = expected_verify_ok_line(REMOTE_PROTOCOL_VERSION, REQUIRED_WORKER_FEATURES);
    let expected_q = shell_quote(&expected_line);
    let host_q = shell_quote(host);
    let max_plus_one = WORKER_COMPAT_VERIFY_LINE_MAX_BYTES + 1;
    let helper_script = "\
_d=\"$1\"; _bin=\"$2\"; _proto=\"$3\"; _max=\"$4\"; shift 4; \
_p=\"\"; _ho=\"\"; _he=\"\"; \
_cleanup() { \
  if [ -n \"$_p\" ]; then \
    kill -TERM -- \"-$_p\" 2>/dev/null || true; \
    sleep 0.05; \
    kill -KILL -- \"-$_p\" 2>/dev/null || true; \
  fi; \
  [ -n \"$_ho\" ] && kill -KILL \"$_ho\" 2>/dev/null || true; \
  [ -n \"$_he\" ] && kill -KILL \"$_he\" 2>/dev/null || true; \
}; \
_on_sig() { _cleanup; trap - EXIT; exit 143; }; \
trap _on_sig TERM INT HUP; \
trap _cleanup EXIT; \
mkfifo \"$_d/out.fifo\" \"$_d/err.fifo\" || exit 1; \
head -c \"$_max\" < \"$_d/out.fifo\" > \"$_d/out\" & _ho=$!; \
head -c \"$_max\" < \"$_d/err.fifo\" > \"$_d/err\" & _he=$!; \
set -m; \
\"$_bin\" worker-compat --verify-protocol \"$_proto\" \"$@\" --verify-line </dev/null > \"$_d/out.fifo\" 2> \"$_d/err.fifo\" & _p=$!; \
set +m; \
wait \"$_p\"; _rc=$?; \
kill -TERM -- \"-$_p\" 2>/dev/null || true; \
sleep 0.05; \
kill -KILL -- \"-$_p\" 2>/dev/null || true; \
_p=\"\"; \
wait \"$_ho\" 2>/dev/null || true; \
wait \"$_he\" 2>/dev/null || true; \
_ho=\"\"; _he=\"\"; \
trap - TERM INT HUP EXIT; \
exit \"$_rc\"";
    let helper_q = shell_quote(helper_script);
    format!(
        "( \
           if ! command -v timeout >/dev/null 2>&1; then \
             printf '[peerswarm-worker-compat] ERROR: required timeout utility missing on %s; refusing to run payload\\n' {host_q} >&2; \
             exit {mismatch_rc}; \
           fi; \
           {resolve}; \
           _ps_d=\"$(mktemp -d \"${{TMPDIR:-/tmp}}/ps-compat.XXXXXX\" 2>/dev/null || true)\"; \
           if [ -z \"$_ps_d\" ] || [ ! -d \"$_ps_d\" ]; then \
             printf '[peerswarm-worker-compat] ERROR: failed creating temp dir for startup compat check on %s; refusing to run payload\\n' {host_q} >&2; \
             exit {mismatch_rc}; \
           fi; \
           _ps_rc=0; \
           timeout -k 2 {timeout_secs} bash -c {helper_q} _ \"$_ps_d\" \"$_ps_bin\" {proto} {max_plus_one}{feat_args} </dev/null >/dev/null 2>&1 || _ps_rc=$?; \
           _ps_exp=\"$(printf '%s\\n:' {expected_q})\"; \
           _ps_cap=\"$(tr '\\0' '?' < \"$_ps_d/out\" 2>/dev/null || true; printf ':')\"; \
           _ps_err=\"$(head -c 256 \"$_ps_d/err\" 2>/dev/null | tr '\\0\\r\\n' '   ' || true)\"; \
           rm -rf \"$_ps_d\" 2>/dev/null || true; \
           if [ \"$_ps_rc\" -ne 0 ] || [ \"$_ps_cap\" != \"$_ps_exp\" ]; then \
             printf '[peerswarm-worker-compat] ERROR: worker startup compatibility self-check failed on %s (bin=%s rc=%s err=%s); refusing to run job payload\\n' {host_q} \"$_ps_bin\" \"$_ps_rc\" \"$_ps_err\" >&2; \
             exit {mismatch_rc}; \
           fi \
         )",
        host_q = host_q,
        mismatch_rc = EXIT_WORKER_COMPAT_MISMATCH,
        resolve = resolve,
        timeout_secs = timeout_secs,
        helper_q = helper_q,
        proto = REMOTE_PROTOCOL_VERSION,
        max_plus_one = max_plus_one,
        feat_args = feat_args,
        expected_q = expected_q,
    )
}

/// Probe a remote worker over SSH (`peerswarm worker-compat`) via `run_ssh_bounded_strict_capped`
/// (own process group, strict `MAX + 1` byte abort, bounded timeout, stop-signal propagation, and
/// post-exit process-group cleanup). NEVER cached; fails closed on every error mode (Review #267 I3).
pub fn probe_remote_worker_compat_with_interrupt(
    ws: &Workspace,
    host: &str,
    timeout: Duration,
    interrupt_flag: Option<&AtomicI32>,
) -> std::result::Result<WorkerCompatInfo, WorkerCompatProbeError> {
    let script = build_remote_compat_probe_script(ws, host);
    let deadline = Instant::now() + timeout;

    let out = match run_ssh_bounded_strict_capped(
        host,
        &script,
        deadline,
        WORKER_COMPAT_MAX_OUTPUT_BYTES,
        interrupt_flag,
    ) {
        BoundedSshOutcome::Interrupted(sig) => {
            return Err(WorkerCompatProbeError::Interrupted(sig));
        }
        BoundedSshOutcome::TimedOut => {
            return Err(WorkerCompatProbeError::Failed(anyhow!(
                "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
                 timed out after {}s waiting for `peerswarm worker-compat` over SSH (host may be offline, hung, or unreachable).",
                timeout.as_secs()
            )));
        }
        BoundedSshOutcome::OutputExceeded { stream } => {
            return Err(WorkerCompatProbeError::Failed(anyhow!(
                "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
                 oversized reply on {stream} (> {} bytes) from `peerswarm worker-compat`. \
                 Check for noisy SSH login output or a misbehaving worker binary on '{host}'.",
                WORKER_COMPAT_MAX_OUTPUT_BYTES
            )));
        }
        BoundedSshOutcome::SpawnFailed(err) => {
            return Err(WorkerCompatProbeError::Failed(anyhow!(
                "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
                 failed spawning ssh: {err}"
            )));
        }
        BoundedSshOutcome::Output(o) => o,
    };

    if out.stdout.len() > WORKER_COMPAT_MAX_OUTPUT_BYTES
        || out.stderr.len() > WORKER_COMPAT_MAX_OUTPUT_BYTES
    {
        return Err(WorkerCompatProbeError::Failed(anyhow!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}': \
             oversized reply (> {} bytes) from `peerswarm worker-compat`. \
             Check for noisy SSH login output or a misbehaving worker binary on '{host}'.",
            WORKER_COMPAT_MAX_OUTPUT_BYTES
        )));
    }

    let stdout_str = String::from_utf8_lossy(&out.stdout);
    let stderr_str = String::from_utf8_lossy(&out.stderr);
    let stderr_safe = sanitize_stderr_for_error(ws, &stderr_str, 320);

    if !out.status.success() {
        let code_str = out
            .status
            .code()
            .map(|c| c.to_string())
            .unwrap_or_else(|| "signal".to_string());
        let stderr_low = stderr_str.to_ascii_lowercase();
        let hint = match out.status.code() {
            None => format!(
                "SSH or remote worker process terminated by signal (crash/killed) on '{host}'."
            ),
            Some(255) => format!(
                "SSH transport failed (host '{host}' unreachable/offline or auth refused)."
            ),
            Some(127) => format!(
                "`peerswarm` worker binary not found on '{host}' (checked configured peerswarm_bin / PATH / ~/.local/bin/peerswarm)."
            ),
            Some(124) => format!(
                "Remote `peerswarm worker-compat` timed out on '{host}' after {WORKER_COMPAT_REMOTE_TIMEOUT_SECS}s (terminated by remote timeout)."
            ),
            Some(78) if stderr_low.contains("timeout utility missing") => format!(
                "Required `timeout` utility is missing on '{host}'; refusing remote dispatch."
            ),
            Some(126) => format!(
                "`peerswarm` worker binary on '{host}' is not executable, wrong architecture, or permission denied."
            ),
            Some(2)
                if stderr_low.contains("unrecognized subcommand")
                    || stderr_low.contains("unexpected argument")
                    || stderr_low.contains("worker-compat")
                    || stderr_safe.is_empty() =>
            {
                format!(
                    "Worker binary on '{host}' appears older and missing `peerswarm worker-compat` \
                     (expected remote_protocol_version={REMOTE_PROTOCOL_VERSION}). Update `peerswarm` on '{host}' first."
                )
            }
            Some(other) => format!(
                "Remote `peerswarm worker-compat` command failed on '{host}' with exit code {other}."
            ),
        };
        let detail = if stderr_safe.is_empty() {
            String::new()
        } else {
            format!(" stderr={stderr_safe:?}")
        };
        return Err(WorkerCompatProbeError::Failed(anyhow!(
            "[peerswarm-worker-compat] compatibility check failed for host '{host}' (exit {code_str}): {hint}{detail}"
        )));
    }

    parse_and_validate_worker_compat_reply_for_workspace(
        ws,
        host,
        &stdout_str,
        REMOTE_PROTOCOL_VERSION,
        REQUIRED_WORKER_FEATURES,
    )
    .map_err(WorkerCompatProbeError::Failed)
}

/// Convenience wrapper for coordinator C1 (`run_job`) without a supervisor interrupt flag.
pub fn probe_remote_worker_compat(
    ws: &Workspace,
    host: &str,
    timeout: Duration,
) -> Result<WorkerCompatInfo> {
    probe_remote_worker_compat_with_interrupt(ws, host, timeout, None)
        .map_err(WorkerCompatProbeError::into_anyhow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_worker_compat_validation_cross_arch_protocol_features_and_errors() {
        // 1. Compatible cross-arch worker with different git_sha -> PASS!
        let cross_arch = r#"{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1","extra_future_feat"],"arch":"aarch64","pkg_version":"0.1.0","git_sha":"abcdef123456"}"#;
        let info = parse_and_validate_worker_compat_reply(
            "spark-arm",
            cross_arch,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap();
        assert_eq!(info.arch, "aarch64");

        // 2a. Newer worker (v2 > coordinator v1) -> FAIL CLOSED with direction-accurate guidance (I5)!
        let newer_proto = r#"{"remote_protocol_version":2,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.2.0","git_sha":"deadbeef"}"#;
        let err_newer = parse_and_validate_worker_compat_reply(
            "maxq",
            newer_proto,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_newer.contains("maxq")
                && err_newer.contains("expected 1, got 2")
                && err_newer.contains("is newer"),
            "unexpected newer-worker error: {err_newer}"
        );

        // 2b. Older worker (v1 < coordinator v2) -> FAIL CLOSED telling operator to update worker (I5)!
        let older_proto = r#"{"remote_protocol_version":1,"features":["remote_unit_v1","worker_startup_verify_v1"],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"oldsha"}"#;
        let err_older = parse_and_validate_worker_compat_reply(
            "maxq",
            older_proto,
            2,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_older.contains("maxq")
                && err_older.contains("expected 2, got 1")
                && err_older.contains("is older"),
            "unexpected older-worker error: {err_older}"
        );

        // 3. Missing required feature -> FAIL CLOSED naming missing feature!
        let missing_feat = r#"{"remote_protocol_version":1,"features":["remote_unit_v1"],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"111111"}"#;
        let err_feat = parse_and_validate_worker_compat_reply(
            "maxq",
            missing_feat,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(err_feat.contains("worker_startup_verify_v1") && err_feat.contains("maxq"));

        // 4. Control chars in worker fields are escaped in errors (NIT 6)!
        let ctrl_proto = r#"{"remote_protocol_version":2,"features":["remote_unit_v1"],"arch":"x86\u001b[31m","pkg_version":"0.2\nFAKE","git_sha":"abc\rdef"}"#;
        let err_ctrl = parse_and_validate_worker_compat_reply(
            "maxq",
            ctrl_proto,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(!err_ctrl.contains('\x1b'), "raw ESC leaked: {err_ctrl:?}");
        assert!(!err_ctrl.contains('\r'), "raw CR leaked: {err_ctrl:?}");
        assert!(!err_ctrl.contains('\n'), "raw LF leaked: {err_ctrl:?}");

        // 5. SSH banner + JSON -> FAIL CLOSED with clear extra-output guidance (NIT 5)!
        let banner_json = format!("Welcome to Ubuntu\n{cross_arch}");
        let err_banner = parse_and_validate_worker_compat_reply(
            "maxq",
            &banner_json,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err_banner.contains("Extra SSH login banner"),
            "expected extra-SSH-output guidance, got: {err_banner}"
        );

        // 6. Malformed JSON, empty, oversized -> FAIL CLOSED!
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
        let huge = "x".repeat(WORKER_COMPAT_MAX_OUTPUT_BYTES + 1);
        assert!(parse_and_validate_worker_compat_reply(
            "maxq",
            &huge,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err()
        .to_string()
        .contains("oversized"));

        // 7. peerswarm_bin path validation & consistent `~/` expansion (NIT 2)!
        assert_eq!(
            remote_peerswarm_bin_shell_expr("/usr/local/bin/peerswarm").unwrap(),
            "/usr/local/bin/peerswarm"
        );
        assert_eq!(
            remote_peerswarm_bin_shell_expr("~/.local/bin/peerswarm").unwrap(),
            "\"$HOME/\".local/bin/peerswarm"
        );
        assert!(remote_peerswarm_bin_shell_expr("peerswarm").is_err());
        assert!(remote_peerswarm_bin_shell_expr("./peerswarm").is_err());
        assert!(remote_peerswarm_bin_shell_expr("~/").is_err());
        assert!(remote_peerswarm_bin_shell_expr("/bin/peerswarm\n").is_err());

        // 8. Queued-job policy monotonicity (I1):
        assert_eq!(
            resolve_queued_worker_compat_policy(None, WorkerCompatPolicy::Legacy),
            WorkerCompatPolicy::Legacy
        );
        assert_eq!(
            resolve_queued_worker_compat_policy(None, WorkerCompatPolicy::Required),
            WorkerCompatPolicy::Required
        );
        assert_eq!(
            resolve_queued_worker_compat_policy(
                Some(WorkerCompatPolicy::Required),
                WorkerCompatPolicy::Legacy
            ),
            WorkerCompatPolicy::Required
        );
        assert_eq!(
            resolve_queued_worker_compat_policy(
                Some(WorkerCompatPolicy::Legacy),
                WorkerCompatPolicy::Required
            ),
            WorkerCompatPolicy::Required
        );
        assert_eq!(
            resolve_queued_worker_compat_policy(
                Some(WorkerCompatPolicy::Legacy),
                WorkerCompatPolicy::Legacy
            ),
            WorkerCompatPolicy::Legacy
        );
    }

    #[test]
    fn test_worker_compat_feature_contract_links_real_unit_command() {
        // Review #267 NIT 4: tie `remote_unit_v1` and `worker_startup_verify_v1` to the real
        // coordinator-generated unit command (lease env vars, claim lock/fence, CARGO_BUILD_JOBS,
        // atomic exit file, and positive-token timeout-bounded startup check).
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"[project]
name = "demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[[remote_hosts]]
host = "maxq"
worker_compat = "required"

[[remote_hosts]]
host = "kakapo"
worker_compat = "legacy"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        let layout = crate::jobs::RemoteLayout {
            remote_units_dir: "/tmp/units".to_string(),
            remote_repo_root: Some("/tmp/repo".to_string()),
            remote_state_dir: Some("/tmp/repo/peerswarm.state".to_string()),
        };
        let lease = crate::jobs::RemoteLeaseEnv {
            locks_csv: "maxq-build",
            fence_id: "42:7",
            remote_host: "maxq",
            claim_dir: "/tmp/units/u1.claim",
            parent_alloc_slots_json: "{\"maxq-build\":1}",
            parent_exclusive: false,
            parent_release_by_epoch: None,
            compat_prefix: Some("CUTEAFD_HW"),
            default_build_jobs: Some(8),
        };
        let cmd_req = crate::jobs::build_remote_unit_command(
            &ws,
            "maxq",
            WorkerCompatPolicy::Required,
            &layout,
            "/tmp/wd",
            "u1",
            "echo HI",
            true,
            90,
            Some(&lease),
            42,
            Some(36),
        );
        // `remote_unit_v1` interface contract:
        assert!(cmd_req.contains("flock -x 9"));
        assert!(cmd_req.contains("PEERSWARM_LOCKS_HELD=maxq-build"));
        assert!(cmd_req.contains("PEERSWARM_REMOTE_FENCE_ID=42:7"));
        assert!(cmd_req.contains("PEERSWARM_REMOTE_CLAIM_DIR=/tmp/units/u1.claim"));
        assert!(cmd_req.contains("CARGO_BUILD_JOBS=8"));
        assert!(cmd_req.contains("PEERSWARM_REMOTE_EXIT"));
        // `worker_startup_verify_v1` positive-token + timeout contract:
        assert!(cmd_req.contains("--verify-line"));
        assert!(cmd_req.contains("timeout -k 2 10"));
        assert!(cmd_req.contains("PEERSWARM_WORKER_COMPAT_OK v1 remote_unit_v1,worker_startup_verify_v1"));

        // Explicit `legacy` skips unit startup compat check and emits visibility line:
        let cmd_leg = crate::jobs::build_remote_unit_command(
            &ws,
            "kakapo",
            WorkerCompatPolicy::Legacy,
            &layout,
            "/tmp/wd",
            "u2",
            "echo HI",
            true,
            90,
            Some(&lease),
            43,
            None,
        );
        assert!(!cmd_leg.contains("--verify-line"));
        assert!(cmd_leg.contains("worker_compat=legacy"));

        // Review #283 NIT 3 + Review #345 Nit 3: remote C1/C2 probe wraps worker-compat in
        // `timeout -k 1 5` (6s total < 10s local deadline) and fails closed if missing.
        let probe_script = build_remote_compat_probe_script(&ws, "maxq");
        assert!(
            probe_script.contains("command -v timeout")
                && probe_script.contains("exec timeout -k 1 5 \"$_ps_bin\" worker-compat"),
            "remote probe script must hard-bound worker-compat with timeout -k 1 5: {probe_script}"
        );
    }

    #[test]
    fn test_worker_compat_review283_nit7_json_parse_error_redacted_and_bounded() {
        // Review #283 NIT 7: valid JSON syntax with a long secret-like string in a numeric field
        // must produce ONE redacted, shortened error message (never leaking the raw token via
        // an unredacted `serde_json::Error` cause chain).
        let secret_buf = format!(
            "{}{}{}",
            "sk-or",
            "-v1-",
            "deadbeefcafebabe0123456789abcdef0123456789abcdef0123456789abcdef"
        );
        let secret: &str = &secret_buf;
        let padding = "A".repeat(400);
        let hostile_json = format!(
            r#"{{"remote_protocol_version":"Bearer {secret} {padding}","features":[],"arch":"x86_64","pkg_version":"0.1.0","git_sha":"abc"}}"#
        );
        let err = parse_and_validate_worker_compat_reply(
            "maxq",
            &hostile_json,
            REMOTE_PROTOCOL_VERSION,
            REQUIRED_WORKER_FEATURES,
        )
        .unwrap_err();
        let full_chain = format!("{err:#}");
        assert!(
            !full_chain.contains(secret),
            "NIT 7: secret leaked in JSON parse error chain: {full_chain}"
        );
        assert!(
            full_chain.len() < 750,
            "NIT 7: JSON parse error chain not length-bounded ({} bytes): {full_chain}",
            full_chain.len()
        );
        assert!(
            err.chain().count() == 1,
            "NIT 7: expected single pre-sanitized error with no raw inner serde_json cause"
        );
    }

    #[test]
    fn test_worker_compat_review283_nit2_unit_check_hard_bounds_background_child_holding_stdio() {
        // Review #283 NIT 2: verify the generated unit startup check terminates promptly (NEVER
        // waiting 60s on `tee`!) when a rogue worker binary spawns a background `sleep 60` holding
        // stdout & stderr open (both same-PGID child and setsid-detached child), and cleans up
        // same-PGID children immediately.
        use std::os::unix::fs::PermissionsExt;
        use std::process::Command;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"[project]
name = "demo"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[[remote_hosts]]
host = "maxq"
worker_compat = "required"
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        let snippet = build_worker_startup_compat_check_snippet_with_timeout(&ws, "maxq", 2);

        // Case A: rogue worker spawns same-PGID `sleep 60` holding stdout+stderr open and exits 1.
        // Must kill `sleep 60` immediately, exit 78 in << 2s, and never block `tee`!
        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let pid_file_a = tmp.path().join("child_a.pid");
        let fake_a = bin_dir.join("peerswarm");
        std::fs::write(
            &fake_a,
            format!(
                "#!/usr/bin/env bash\n\
                 sleep 60 &\n\
                 echo $! > {}\n\
                 echo 'bad worker' >&2\n\
                 exit 1\n",
                shell_quote(&pid_file_a.display().to_string())
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_a, std::fs::Permissions::from_mode(0o755)).unwrap();

        let log_a = tmp.path().join("unit_a.log");
        let unit_a = format!(
            "set +e; ( {snippet} && echo PAYLOAD_MUST_NOT_RUN ) 2>&1 | tee -a {}; exit \"${{PIPESTATUS[0]}}\"",
            shell_quote(&log_a.display().to_string())
        );
        let t0 = Instant::now();
        let out_a = Command::new("bash")
            .args(["-c", &unit_a])
            .env("PATH", format!("{}:/usr/bin:/bin", bin_dir.display()))
            .output()
            .unwrap();
        let elapsed_a = t0.elapsed();
        assert_eq!(out_a.status.code(), Some(EXIT_WORKER_COMPAT_MISMATCH));
        assert!(
            elapsed_a < Duration::from_secs(5),
            "NIT 2 Case A: unit check + tee stalled for {elapsed_a:?}"
        );
        assert!(!String::from_utf8_lossy(&out_a.stdout).contains("PAYLOAD_MUST_NOT_RUN"));
        let child_pid_a: i32 = std::fs::read_to_string(&pid_file_a)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // Verify the background `sleep 60` was actually killed (not leaked!); poll briefly
        // and tolerate transient zombie state `Z` while init reaps the killed process.
        let reap_dl = Instant::now() + Duration::from_secs(2);
        let mut child_gone = false;
        while Instant::now() < reap_dl {
            if unsafe { libc::kill(child_pid_a, 0) } == -1 {
                child_gone = true;
                break;
            }
            if let Ok(stat) = std::fs::read_to_string(format!("/proc/{child_pid_a}/stat")) {
                if let Some(rp) = stat.rfind(')') {
                    if stat[rp + 1..].trim_start().starts_with('Z') {
                        child_gone = true;
                        break;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            child_gone,
            "NIT 2 Case A: background child pid {child_pid_a} leaked!"
        );

        // Case B: rogue worker spawns a `setsid` session-detached child holding stderr open AND
        // prints the valid line! Outer `timeout -k 2 2` must still refuse (exit 78) at ~2s and
        // `tee` must finish immediately without waiting 60s!
        let pid_file_b = tmp.path().join("child_b.pid");
        let expected_ok = expected_verify_ok_line(REMOTE_PROTOCOL_VERSION, REQUIRED_WORKER_FEATURES);
        std::fs::write(
            &fake_a,
            format!(
                "#!/usr/bin/env bash\n\
                 setsid sleep 60 </dev/null >/dev/null &\n\
                 echo $! > {}\n\
                 sleep 0.2\n\
                 printf '%s\\n' {}\n\
                 exit 0\n",
                shell_quote(&pid_file_b.display().to_string()),
                shell_quote(&expected_ok),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_a, std::fs::Permissions::from_mode(0o755)).unwrap();

        let log_b = tmp.path().join("unit_b.log");
        let unit_b = format!(
            "set +e; ( {snippet} && echo PAYLOAD_MUST_NOT_RUN ) 2>&1 | tee -a {}; exit \"${{PIPESTATUS[0]}}\"",
            shell_quote(&log_b.display().to_string())
        );
        let t1 = Instant::now();
        let out_b = Command::new("bash")
            .args(["-c", &unit_b])
            .env("PATH", format!("{}:/usr/bin:/bin", bin_dir.display()))
            .output()
            .unwrap();
        let elapsed_b = t1.elapsed();
        // Clean up the test's setsid sleep immediately so the test leaves zero background procs!
        if let Ok(raw) = std::fs::read_to_string(&pid_file_b) {
            if let Ok(pid) = raw.trim().parse::<i32>() {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
        assert_eq!(out_b.status.code(), Some(EXIT_WORKER_COMPAT_MISMATCH));
        assert!(
            elapsed_b < Duration::from_secs(7),
            "NIT 2 Case B: unit check + tee waited past hard timeout ({elapsed_b:?})"
        );
        assert!(!String::from_utf8_lossy(&out_b.stdout).contains("PAYLOAD_MUST_NOT_RUN"));
    }

    #[test]
    fn test_review311_i1_build_git_rerun_hints_all_five_cases() {
        use crate::build_git_hints::collect_git_rerun_hints;

        // (a) Normal checkout with loose ref: watches HEAD, exact loose ref, packed-refs — NEVER `.git`!
        let tmp_a = tempfile::tempdir().unwrap();
        let git_a = tmp_a.path().join(".git");
        std::fs::create_dir_all(git_a.join("refs/heads")).unwrap();
        std::fs::write(git_a.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(git_a.join("refs/heads/main"), "0123456789abcdef\n").unwrap();
        std::fs::write(git_a.join("packed-refs"), "# pack-refs\n").unwrap();
        let hints_a = collect_git_rerun_hints(tmp_a.path());
        assert_eq!(
            hints_a,
            vec![
                git_a.join("HEAD"),
                git_a.join("refs/heads/main"),
                git_a.join("packed-refs"),
            ],
            "case (a) normal checkout hints mismatch: {hints_a:?}"
        );
        assert!(!hints_a.contains(&git_a));

        // (b) Linked worktree (`commondir` present): skips worktree `git_dir` ref lookup, watches
        //     worktree HEAD + common loose ref + common packed-refs — NEVER `git_dir` or `common`!
        let tmp_b = tempfile::tempdir().unwrap();
        let common_b = tmp_b.path().join("main-repo/.git");
        let wt_git_b = common_b.join("worktrees/task1");
        let wt_root_b = tmp_b.path().join("wt-task1");
        std::fs::create_dir_all(common_b.join("refs/heads/work/agy")).unwrap();
        std::fs::create_dir_all(&wt_git_b).unwrap();
        std::fs::create_dir_all(&wt_root_b).unwrap();
        std::fs::write(
            wt_root_b.join(".git"),
            format!("gitdir: {}\n", wt_git_b.display()),
        )
        .unwrap();
        std::fs::write(wt_git_b.join("commondir"), "../..\n").unwrap();
        std::fs::write(wt_git_b.join("HEAD"), "ref: refs/heads/work/agy/demo\n").unwrap();
        std::fs::write(common_b.join("refs/heads/work/agy/demo"), "deadbeef\n").unwrap();
        std::fs::write(common_b.join("packed-refs"), "# pack-refs\n").unwrap();
        let common_rel = wt_git_b.join("../..");
        let hints_b = collect_git_rerun_hints(&wt_root_b);
        assert_eq!(
            hints_b,
            vec![
                wt_git_b.join("HEAD"),
                common_rel.join("refs/heads/work/agy/demo"),
                common_rel.join("packed-refs"),
            ],
            "case (b) linked worktree hints mismatch: {hints_b:?}"
        );
        assert!(!hints_b.contains(&wt_git_b), "must NEVER watch worktree git_dir");
        assert!(!hints_b.contains(&common_rel), "must NEVER watch common git_dir");

        // (c) Detached HEAD: watches HEAD + packed-refs only — NEVER `.git`!
        let tmp_c = tempfile::tempdir().unwrap();
        let git_c = tmp_c.path().join(".git");
        std::fs::create_dir_all(git_c.join("refs/heads")).unwrap();
        std::fs::write(git_c.join("HEAD"), "deadbeefcafebabe0123456789abcdef01234567\n").unwrap();
        std::fs::write(git_c.join("packed-refs"), "# pack-refs\n").unwrap();
        let hints_c = collect_git_rerun_hints(tmp_c.path());
        assert_eq!(
            hints_c,
            vec![git_c.join("HEAD"), git_c.join("packed-refs")],
            "case (c) detached HEAD hints mismatch: {hints_c:?}"
        );

        // (d) Packed namespaced branch (`refs/heads/feature/x` whose `refs/heads/feature/` subdir
        //     does not exist yet, while `refs/heads` DOES exist): walks up to `refs/heads` (strictly
        //     inside `common`/`.git`) — NEVER watches `.git`/`common` itself!
        let tmp_d = tempfile::tempdir().unwrap();
        let git_d = tmp_d.path().join(".git");
        std::fs::create_dir_all(git_d.join("refs/heads")).unwrap();
        std::fs::write(git_d.join("HEAD"), "ref: refs/heads/feature/x\n").unwrap();
        std::fs::write(git_d.join("packed-refs"), "deadbeef refs/heads/feature/x\n").unwrap();
        let hints_d = collect_git_rerun_hints(tmp_d.path());
        assert_eq!(
            hints_d,
            vec![
                git_d.join("HEAD"),
                git_d.join("refs/heads"),
                git_d.join("packed-refs"),
            ],
            "case (d) packed namespaced branch hints mismatch: {hints_d:?}"
        );
        assert!(!hints_d.contains(&git_d));

        // (e) Missing `refs/heads` (and missing `refs/`): stops before `git_dir`, NEVER watches
        //     `git_dir` itself, and falls back cleanly to `HEAD` + `packed-refs`!
        let tmp_e = tempfile::tempdir().unwrap();
        let git_e = tmp_e.path().join(".git");
        std::fs::create_dir_all(&git_e).unwrap();
        std::fs::write(git_e.join("HEAD"), "ref: refs/heads/feature/x\n").unwrap();
        std::fs::write(git_e.join("packed-refs"), "deadbeef refs/heads/feature/x\n").unwrap();
        let hints_e = collect_git_rerun_hints(tmp_e.path());
        assert_eq!(
            hints_e,
            vec![git_e.join("HEAD"), git_e.join("packed-refs")],
            "case (e) missing refs/ must fall back to HEAD + packed-refs without watching .git: {hints_e:?}"
        );
        assert!(!hints_e.contains(&git_e));
    }
}
