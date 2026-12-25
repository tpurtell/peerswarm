use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct ProcStat {
    pub pid: i64,
    pub ppid: i64,
    pub pgid: i64,
    pub state: char,
    pub start_ticks: i64,
    pub comm: String,
}

/// Parse `/proc/<pid>/stat` safely even when `comm` contains spaces or parentheses.
pub fn read_proc_stat(pid: i64) -> Option<ProcStat> {
    if pid <= 0 {
        return None;
    }
    let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let open = text.find('(')?;
    let close = text.rfind(')')?;
    if close <= open {
        return None;
    }
    let comm = text[open + 1..close].to_string();
    let rest = text.get(close + 2..)?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // After `)`: field 0 = state, 1 = ppid, 2 = pgrp (pgid), ..., 19 = starttime (22nd overall field)
    let state = fields.first()?.chars().next()?;
    let ppid = fields.get(1)?.parse::<i64>().ok()?;
    let pgid = fields.get(2)?.parse::<i64>().ok()?;
    let start_ticks = fields.get(19)?.parse::<i64>().ok()?;
    Some(ProcStat {
        pid,
        ppid,
        pgid,
        state,
        start_ticks,
        comm,
    })
}

/// True iff `/proc/<pid>/environ` contains an exact `KEY=VALUE` NUL-delimited entry.
pub fn proc_has_env_entry(pid: i64, key: &str, value: &str) -> bool {
    if pid <= 0 || key.is_empty() {
        return false;
    }
    let Ok(bytes) = std::fs::read(format!("/proc/{pid}/environ")) else {
        return false;
    };
    let needle = format!("{key}={value}");
    let needle_bytes = needle.as_bytes();
    bytes.split(|&b| b == 0).any(|entry| entry == needle_bytes)
}

/// Return all live (non-zombie) processes whose process group ID equals `pgid`.
/// Callers should check `kill(-pgid, 0) == 0` first to avoid unnecessary `/proc` scans.
pub fn live_procs_in_pgid(pgid: i64) -> Vec<ProcStat> {
    if pgid <= 1 {
        return Vec::new();
    }
    let mut result = Vec::new();
    if let Ok(entries) = std::fs::read_dir("/proc") {
        for entry in entries.flatten() {
            let Ok(pid) = entry.file_name().to_string_lossy().parse::<i64>() else {
                continue;
            };
            if let Some(stat) = read_proc_stat(pid) {
                if stat.pgid == pgid && stat.state != 'Z' && stat.state != 'X' {
                    result.push(stat);
                }
            }
        }
    }
    result
}

pub fn current_pid_and_ticks() -> (i64, i64) {
    let pid = std::process::id() as i64;
    let ticks = read_proc_stat(pid).map(|s| s.start_ticks).unwrap_or(0);
    (pid, ticks)
}

/// Current system uptime in Linux clock ticks (`_SC_CLK_TCK`), matching the exact unit and
/// origin of `/proc/<pid>/stat` field 22 (`starttime` / `resource_tickets.pid_start_ticks`).
/// Used at `v29 -> v30` migration so `pool-mode enable` can detect queued tickets inserted by
/// any process that started before the v30 migration (even if it enqueues after migration).
pub fn current_boot_ticks() -> i64 {
    let clk_tck = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let hz = if clk_tck > 0 { clk_tck as f64 } else { 100.0 };
    if let Ok(text) = std::fs::read_to_string("/proc/uptime") {
        if let Some(secs) = text
            .split_whitespace()
            .next()
            .and_then(|s| s.parse::<f64>().ok())
        {
            if secs.is_finite() && secs >= 0.0 {
                return (secs * hz).ceil() as i64;
            }
        }
    }
    current_pid_and_ticks().1
}

/// Current Linux kernel boot UUID (`/proc/sys/kernel/random/boot_id`, trimmed).
/// Returns `None` if unavailable on the host/environment.
pub fn current_boot_id() -> Option<String> {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// True iff `pid` is alive, non-zombie, and (if `expected_start_ticks > 0`) matches its start time.
pub fn is_process_alive(pid: i64, expected_start_ticks: i64) -> bool {
    let Some(stat) = read_proc_stat(pid) else {
        return false;
    };
    if stat.state == 'Z' || stat.state == 'X' {
        return false;
    }
    if expected_start_ticks > 0 && stat.start_ticks != expected_start_ticks {
        return false;
    }
    true
}

/// Walk `/proc` parent links from `start_pid` up to PID 1, returning `(pid, start_ticks)` pairs.
pub fn ancestor_pids(start_pid: i64) -> Vec<(i64, i64)> {
    let mut chain = Vec::new();
    let mut visited = HashSet::new();
    let mut cur = start_pid;
    while cur > 1 && visited.insert(cur) {
        let Some(stat) = read_proc_stat(cur) else {
            break;
        };
        chain.push((stat.pid, stat.start_ticks));
        if stat.ppid <= 1 || stat.ppid == cur {
            break;
        }
        cur = stat.ppid;
    }
    chain
}

/// Return all descendant processes of `root_pid` (including `root_pid` itself if alive).
pub fn process_tree(root_pid: i64) -> Vec<ProcStat> {
    let mut all = Vec::new();
    if let Ok(entries) = std::fs::read_dir("/proc") {
        for entry in entries.flatten() {
            if let Ok(pid) = entry.file_name().to_string_lossy().parse::<i64>() {
                if let Some(stat) = read_proc_stat(pid) {
                    all.push(stat);
                }
            }
        }
    }
    let mut seen = HashSet::new();
    let mut queue = vec![root_pid];
    let mut result = Vec::new();
    while let Some(target) = queue.pop() {
        if !seen.insert(target) {
            continue;
        }
        for s in &all {
            if s.pid == target {
                result.push(s.clone());
            } else if s.ppid == target && !seen.contains(&s.pid) {
                queue.push(s.pid);
            }
        }
    }
    result
}

/// Find PIDs whose `/proc/<pid>/cwd` or `/proc/<pid>/fd/*` points inside `dir`.
pub fn pids_using_path(dir: &Path) -> Vec<(i64, String)> {
    pids_using_path_strict(dir).unwrap_or_default()
}

/// Fail-closed `/proc` scan for active processes referencing `dir` (via `cwd`, `exe`, `root`, or
/// open `fd`s). Returns `Err` if `dir` cannot be canonicalized or `/proc` cannot be enumerated.
/// Note: a narrow TOCTOU window remains between this check and a subsequent filesystem mutation.
pub fn pids_using_path_strict(dir: &Path) -> anyhow::Result<Vec<(i64, String)>> {
    let key = dir
        .canonicalize()
        .map_err(|e| anyhow::anyhow!("failed canonicalizing '{}' for /proc scan: {e}", dir.display()))?;
    let mut map = pids_using_paths_strict(&[key.clone()])?;
    Ok(map.remove(&key).unwrap_or_default())
}

/// Single-pass `/proc` scan mapping each target directory to active `(pid, comm)` users.
pub fn pids_using_paths(dirs: &[std::path::PathBuf]) -> std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>> {
    pids_using_paths_strict(dirs).unwrap_or_default()
}

/// Mapping from lowercase 64-hex Docker container ID to its broad mounts as
/// `(container_destination, canonical_host_source)` pairs.
pub type ContainerMountMap = std::collections::HashMap<String, Vec<(PathBuf, PathBuf)>>;

/// Fail-closed single-pass `/proc` scan mapping each target directory to active `(pid, comm)` users.
pub fn pids_using_paths_strict(
    dirs: &[std::path::PathBuf],
) -> anyhow::Result<std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>>> {
    pids_using_paths_strict_with_container_mounts(dirs, &ContainerMountMap::new())
}

/// Fail-closed single-pass `/proc` scan that also translates container-internal paths opened by
/// processes inside running containers with broad bind mounts (e.g. `/opt/cuteafd-target/<sub/>`
/// mapped back to `<caches>/builds/<sub/>` via `/proc/<pid>/cgroup`).
pub fn pids_using_paths_strict_with_container_mounts(
    dirs: &[std::path::PathBuf],
    container_mounts: &ContainerMountMap,
) -> anyhow::Result<std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>>> {
    scan_proc(
        Path::new("/proc"),
        dirs,
        container_mounts,
        &mut |_| std::thread::sleep(DENIED_RETRY_WAIT),
    )
}

fn is_vanished_proc_err(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ESRCH)
}

fn is_zombie_or_vanished(proc_dir: &Path) -> bool {
    match std::fs::read_to_string(proc_dir.join("stat")) {
        Ok(stat) => {
            // Format: "<pid> (<comm>) <state> ..."
            if let Some(rp) = stat.rfind(')') {
                stat[rp + 1..]
                    .trim_start()
                    .starts_with('Z')
            } else {
                false
            }
        }
        Err(e) => is_vanished_proc_err(&e),
    }
}

fn has_nonzero_capabilities(proc_dir: &Path) -> bool {
    let Ok(status) = std::fs::read_to_string(proc_dir.join("status")) else {
        return false;
    };
    for line in status.lines() {
        if let Some(rest) = line
            .strip_prefix("CapPrm:")
            .or_else(|| line.strip_prefix("CapEff:"))
        {
            let hex = rest.trim();
            if !hex.is_empty() && hex.bytes().any(|b| b != b'0') {
                return true;
            }
        }
    }
    false
}

/// Returns true ONLY for expected Linux kernel `ptrace_may_access` `EACCES` restrictions when
/// running unprivileged (`my_uid != 0`):
/// 1. Process belongs to another UID (`proc_uid != my_uid`),
/// 2. Kernel `SUID_DUMP_DISABLE` (`PR_SET_DUMPABLE=0`, e.g. `sshd-session`, `ssh-agent`, `(sd-pam)`),
///    where the kernel re-owns `/proc/<pid>/{cwd,exe,root,fd}` to `uid 0`, or
/// 3. Same-UID daemon holding elevated Linux capabilities (`CapPrm`/`CapEff != 0`, e.g. user `systemd`, `sparknestd`).
///
/// Ordinary unprivileged same-UID processes return `false` and therefore fail closed on `EACCES`.
///
/// **Non-root `/proc` visibility limit (Review #179 `[I1]`):** when running unprivileged, the Linux
/// kernel hides `/proc/<pid>/{cwd,exe,root,fd}` for processes matching (1)-(3). Absence of a target
/// path in `cmdline` for such a process is ONLY a best-effort heuristic and NEVER proves the process
/// holds no open files or mounts inside the target directory. Callers guarding destructive operations
/// (such as `remove_worktree`) MUST pair this scan with `/proc/self/mountinfo` overlap checks and
/// live SQLite `jobs`/`resource_tickets` checks.
fn is_kernel_ptrace_restricted(proc_dir: &Path, proc_uid: u32, entry_path: &Path, my_uid: u32) -> bool {
    if my_uid == 0 {
        return false;
    }
    if proc_uid != my_uid {
        return true;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // Kernel `PR_SET_DUMPABLE=0` (e.g. `ssh-keygen`, `sshd-session`) re-owns `/proc/<pid>/fd`
        // and links to `GLOBAL_ROOT_UID` (uid 0 on host, or `overflowuid` 65534 inside unprivileged
        // user namespaces like `bwrap --unshare-all`) — in both cases `m.uid() != my_uid`, whereas
        // ordinary unreadable same-UID processes keep `m.uid() == my_uid` and still fail closed.
        if let Ok(m) = std::fs::symlink_metadata(entry_path) {
            if m.uid() != my_uid {
                return true;
            }
        }
        if let Ok(m) = std::fs::symlink_metadata(proc_dir.join("fd")) {
            if m.uid() != my_uid {
                return true;
            }
        }
    }
    has_nonzero_capabilities(proc_dir)
}

/// A same-UID process that refuses `/proc` access is usually in the middle of `execve` (a child
/// another thread just spawned). It is looked at again a few times before the scan fails closed.
const DENIED_RETRIES: u32 = 5;
const DENIED_RETRY_WAIT: std::time::Duration = std::time::Duration::from_millis(20);

/// A scan error from a refused `/proc` read (`EACCES`), which may clear on its own.
#[derive(Debug)]
struct ProcAccessDenied(String);

impl std::fmt::Display for ProcAccessDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ProcAccessDenied {}

fn scan_err(msg: String, e: &std::io::Error) -> anyhow::Error {
    if e.kind() == std::io::ErrorKind::PermissionDenied {
        anyhow::Error::new(ProcAccessDenied(msg))
    } else {
        anyhow::anyhow!(msg)
    }
}

/// Extract the innermost (deepest) lowercase 64-hex Docker container ID from `/proc/<pid>/cgroup`
/// contents (matches cgroup v2 `docker-<64hex>.scope` and cgroup v1 `/docker/<64hex>`, including
/// nested Docker-in-Docker paths like `/docker/<outer>/docker/<inner>`).
pub(crate) fn extract_docker_container_id(cgroup: &str) -> Option<String> {
    let is_hex64 = |s: &str| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit());
    for line in cgroup.lines() {
        let path = line.splitn(3, ':').nth(2).unwrap_or(line);
        let mut innermost: Option<String> = None;
        let mut prev_docker = false;
        for seg in path.split('/') {
            let trimmed = seg.trim();
            if let Some(id) = trimmed
                .strip_prefix("docker-")
                .and_then(|s| s.strip_suffix(".scope"))
            {
                if is_hex64(id) {
                    innermost = Some(id.to_ascii_lowercase());
                }
            } else if prev_docker && is_hex64(trimmed) {
                innermost = Some(trimmed.to_ascii_lowercase());
            }
            prev_docker = trimmed == "docker";
        }
        if innermost.is_some() {
            return innermost;
        }
    }
    None
}

fn is_same_host_mnt_ns(
    proc_dir: &Path,
    self_mnt_ns: Option<&Path>,
    cached: &mut Option<bool>,
) -> bool {
    *cached.get_or_insert_with(|| {
        let Some(mine) = self_mnt_ns else {
            return false;
        };
        std::fs::read_link(proc_dir.join("ns/mnt"))
            .ok()
            .is_some_and(|ns| ns.as_path() == mine)
    })
}

/// Which of `targets` one process uses through its `cwd`, `exe`, `root` or open files, or `None` when
/// it is gone, a zombie or a kernel thread.
fn inspect_pid(
    proc_dir: &Path,
    pid: i64,
    targets: &[std::path::PathBuf],
    my_uid: u32,
    container_mounts: &ContainerMountMap,
    all_broad_pairs: &[(&Path, &Path)],
    self_mnt_ns: Option<&Path>,
) -> anyhow::Result<Option<HashSet<usize>>> {
    let proc_meta = match std::fs::symlink_metadata(&proc_dir) {
        Ok(m) => m,
        Err(e) if is_vanished_proc_err(&e) => return Ok(None),
        Err(e) => {
            return Err(scan_err(format!("failed inspecting {}: {e}", proc_dir.display()), &e));
        }
    };
    #[cfg(unix)]
    let proc_uid = {
        use std::os::unix::fs::MetadataExt;
        proc_meta.uid()
    };
    #[cfg(not(unix))]
    let proc_uid = 0u32;

    // Read cmdline to distinguish kernel threads (empty cmdline + ENOENT exe) and provide
    // fallback target-path detection for kernel-ptrace-restricted daemons.
    let cmdline_bytes = match std::fs::read(proc_dir.join("cmdline")) {
        Ok(b) => Some(b),
        Err(e) if is_vanished_proc_err(&e) => return Ok(None),
        Err(e)
            if e.kind() == std::io::ErrorKind::PermissionDenied
                && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &proc_dir.join("cmdline"), my_uid) =>
        {
            None
        }
        Err(e) => {
            return Err(scan_err(format!("failed reading {}/cmdline: {e}", proc_dir.display()), &e));
        }
    };
    let is_empty_cmdline = cmdline_bytes.as_deref().map(|b| b.is_empty()).unwrap_or(false);
    if is_empty_cmdline {
        // Kernel threads (and zombies) have empty cmdline and missing/ENOENT exe.
        match std::fs::read_link(proc_dir.join("exe")) {
            Err(e) if is_vanished_proc_err(&e) => return Ok(None),
            Err(e)
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &proc_dir.join("exe"), my_uid) =>
            {
                return Ok(None)
            }
            _ => {}
        }
        if is_zombie_or_vanished(&proc_dir) {
            return Ok(None);
        }
    }

    let mut matched: HashSet<usize> = HashSet::new();
    let mut saw_ptrace_eacces = false;
    let mut pid_container_mounts: Option<Option<&[(PathBuf, PathBuf)]>> = None;
    let mut same_host_mnt_ns: Option<bool> = None;

    let mut match_link = |link_target: &Path, matched: &mut HashSet<usize>| {
        for (i, t) in targets.iter().enumerate() {
            if !matched.contains(&i) && link_target.starts_with(t) {
                matched.insert(i);
            }
        }
        if matched.len() < targets.len()
            && !all_broad_pairs.is_empty()
            && all_broad_pairs.iter().any(|(dst, _)| link_target.starts_with(dst))
        {
            let mounts = *pid_container_mounts.get_or_insert_with(|| {
                let raw = std::fs::read_to_string(proc_dir.join("cgroup")).ok()?;
                let cid = extract_docker_container_id(&raw)?;
                container_mounts.get(&cid).map(Vec::as_slice)
            });
            if let Some(ms) = mounts {
                for (dst, host_src) in ms {
                    if let Ok(rel) = link_target.strip_prefix(dst) {
                        if rel.as_os_str().is_empty() {
                            continue;
                        }
                        let host_path = host_src.join(rel);
                        for (i, t) in targets.iter().enumerate() {
                            if !matched.contains(&i) && host_path.starts_with(t) {
                                matched.insert(i);
                            }
                        }
                    }
                }
            } else if !is_same_host_mnt_ns(proc_dir, self_mnt_ns, &mut same_host_mnt_ns) {
                // Fail closed (Review #2918 I1): link target lies under a known broad container
                // destination, this PID is not proven to be in the host mount namespace, and its
                // cgroup cannot be mapped to a known snapshot container (e.g., podman
                // `libpod-<id>.scope`, containerd `cri-containerd-<id>.scope`, unreadable cgroup,
                // nested DinD inner container, or a container started after the snapshot).
                // Protect every candidate target under any host source mapped to that destination.
                for (dst, host_src) in all_broad_pairs {
                    if link_target.starts_with(dst) {
                        for (i, t) in targets.iter().enumerate() {
                            if !matched.contains(&i) && (t.starts_with(host_src) || host_src.starts_with(t)) {
                                matched.insert(i);
                            }
                        }
                    }
                }
            }
        }
    };

    for link_name in ["cwd", "exe", "root"] {
        let link_path = proc_dir.join(link_name);
        match std::fs::read_link(&link_path) {
            Ok(link_target) => {
                match_link(&link_target, &mut matched);
            }
            Err(e) if is_vanished_proc_err(&e) => {
                if is_zombie_or_vanished(&proc_dir) {
                    break;
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &link_path, my_uid) =>
            {
                saw_ptrace_eacces = true;
            }
            Err(e) => {
                return Err(scan_err(format!("uncertain active-process inspection: failed reading {} (pid={pid}, uid={proc_uid}): {e}", link_path.display()), &e));
            }
        }
    }

    if matched.len() < targets.len() {
        let fd_dir = proc_dir.join("fd");
        match std::fs::read_dir(&fd_dir) {
            Ok(fds) => {
                for fd_res in fds {
                    let fd = match fd_res {
                        Ok(f) => f,
                        Err(e) if is_vanished_proc_err(&e) => continue,
                        Err(e) => {
                            return Err(scan_err(format!("uncertain active-process inspection: failed iterating {} (pid={pid}): {e}", fd_dir.display()), &e));
                        }
                    };
                    match std::fs::read_link(fd.path()) {
                        Ok(link) => {
                            match_link(&link, &mut matched);
                            if matched.len() == targets.len() {
                                break;
                            }
                        }
                        Err(e) if is_vanished_proc_err(&e) => continue,
                        Err(e)
                            if e.kind() == std::io::ErrorKind::PermissionDenied
                                && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &fd.path(), my_uid) =>
                        {
                            saw_ptrace_eacces = true;
                            continue;
                        }
                        Err(e) => {
                            return Err(scan_err(format!("uncertain active-process inspection: failed reading fd {} (pid={pid}): {e}", fd.path().display()), &e));
                        }
                    }
                }
            }
            Err(e) if is_vanished_proc_err(&e) => {}
            Err(e)
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &fd_dir, my_uid) =>
            {
                saw_ptrace_eacces = true;
            }
            Err(e) => {
                return Err(scan_err(format!("uncertain active-process inspection: failed reading {} (pid={pid}, uid={proc_uid}): {e}", fd_dir.display()), &e));
            }
        }
    }

    // Best-effort heuristic for kernel-ptrace-restricted processes whose `cwd`/`exe`/`root`/`fd`
    // are hidden from non-root callers: if `cmdline` directly references a target path (or its
    // container-mapped path via a broad bind mount), flag it as active. NOTE: absence of a cmdline
    // match does NOT prove no open files/mounts exist for privileged or other-UID processes
    // (Review #179 `[I1]`).
    if saw_ptrace_eacces && matched.len() < targets.len() {
        if let Some(ref raw_cmd) = cmdline_bytes {
            let cmd_str = String::from_utf8_lossy(raw_cmd);
            for (i, t) in targets.iter().enumerate() {
                if !matched.contains(&i) {
                    if let Some(ts) = t.to_str() {
                        if cmd_str.contains(ts) {
                            matched.insert(i);
                        }
                    }
                }
            }
            if matched.len() < targets.len()
                && !all_broad_pairs.is_empty()
                && all_broad_pairs
                    .iter()
                    .any(|(dst, _)| dst.to_str().is_some_and(|s| cmd_str.contains(s)))
            {
                let mounts = *pid_container_mounts.get_or_insert_with(|| {
                    let raw = std::fs::read_to_string(proc_dir.join("cgroup")).ok()?;
                    let cid = extract_docker_container_id(&raw)?;
                    container_mounts.get(&cid).map(Vec::as_slice)
                });
                if let Some(ms) = mounts {
                    for (dst, host_src) in ms {
                        for (i, t) in targets.iter().enumerate() {
                            if matched.contains(&i) {
                                continue;
                            }
                            if let Ok(rel) = t.strip_prefix(host_src) {
                                if rel.as_os_str().is_empty() {
                                    continue;
                                }
                                let mapped = dst.join(rel);
                                if let Some(ms_str) = mapped.to_str() {
                                    if cmd_str.contains(ms_str) {
                                        matched.insert(i);
                                    }
                                }
                            }
                        }
                    }
                } else if !is_same_host_mnt_ns(proc_dir, self_mnt_ns, &mut same_host_mnt_ns) {
                    // Fail closed (Review #2918 I1): ptrace-restricted process mentions a known
                    // broad destination in cmdline and cannot be mapped to a known container or
                    // the host mount namespace.
                    for (dst, host_src) in all_broad_pairs {
                        if dst.to_str().is_some_and(|s| cmd_str.contains(s)) {
                            for (i, t) in targets.iter().enumerate() {
                                if !matched.contains(&i) && (t.starts_with(host_src) || host_src.starts_with(t)) {
                                    matched.insert(i);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(Some(matched))
}

/// Fail-closed `/proc` scanner parameterized by `proc_root` for deterministic unit testing
/// (Review #176 I1): distinguishes vanished processes (`ENOENT`/`ESRCH`), zombies, kernel
/// threads (empty `cmdline` + `ENOENT` `exe`), and expected kernel `ptrace_may_access` EACCES
/// from genuine inspection uncertainty (failing closed on unreadable ordinary same-UID processes
/// or unexpected I/O errors).
#[cfg(test)]
fn pids_using_paths_strict_in_proc(
    proc_root: &Path,
    dirs: &[std::path::PathBuf],
) -> anyhow::Result<std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>>> {
    scan_proc(
        proc_root,
        dirs,
        &ContainerMountMap::new(),
        &mut |_| std::thread::sleep(DENIED_RETRY_WAIT),
    )
}

/// The scan itself; `wait` runs before each new look at a process that refused access.
fn scan_proc(
    proc_root: &Path,
    dirs: &[std::path::PathBuf],
    container_mounts: &ContainerMountMap,
    wait: &mut dyn FnMut(&Path),
) -> anyhow::Result<std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>>> {
    let mut result: std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>> =
        std::collections::HashMap::new();
    if dirs.is_empty() {
        return Ok(result);
    }
    let mut targets = Vec::with_capacity(dirs.len());
    for d in dirs {
        let canon = d
            .canonicalize()
            .map_err(|e| anyhow::anyhow!("failed canonicalizing '{}' for /proc scan: {e}", d.display()))?;
        targets.push(canon);
    }
    let mut seen_pairs: HashSet<(&Path, &Path)> = HashSet::new();
    let mut all_broad_pairs: Vec<(&Path, &Path)> = Vec::new();
    for mounts in container_mounts.values() {
        for (dst, host_src) in mounts {
            let pair = (dst.as_path(), host_src.as_path());
            if seen_pairs.insert(pair) {
                all_broad_pairs.push(pair);
            }
        }
    }
    let self_mnt_ns = std::fs::read_link(proc_root.join("self/ns/mnt")).ok();
    let my_pid = std::process::id() as i64;
    #[cfg(unix)]
    let my_uid = unsafe { libc::geteuid() };

    let entries = std::fs::read_dir(proc_root)
        .map_err(|e| anyhow::anyhow!("failed reading {} for active-process scan: {e}", proc_root.display()))?;
    for entry_res in entries {
        let entry = entry_res
            .map_err(|e| anyhow::anyhow!("error iterating {} directory: {e}", proc_root.display()))?;
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i64>() else {
            continue;
        };
        if pid == my_pid {
            continue;
        }
        let proc_dir = entry.path();
        // A refused read is looked at again a few times; if it is still refused, the scan fails closed.
        let mut attempt = 0;
        let matched = loop {
            match inspect_pid(
                &proc_dir,
                pid,
                &targets,
                my_uid,
                container_mounts,
                &all_broad_pairs,
                self_mnt_ns.as_deref(),
            ) {
                Ok(m) => break m.unwrap_or_default(),
                Err(e) if attempt < DENIED_RETRIES && e.downcast_ref::<ProcAccessDenied>().is_some() => {
                    attempt += 1;
                    wait(&proc_dir);
                }
                Err(e) => return Err(e),
            }
        };
        if !matched.is_empty() {
            let comm = read_proc_stat(pid).map(|s| s.comm).unwrap_or_default();
            for i in matched {
                result
                    .entry(targets[i].clone())
                    .or_default()
                    .push((pid, comm.clone()));
            }
        }
    }
    Ok(result)
}

/// Unescape octal escapes (`\040`, `\011`, `\012`, `\134`) used in `/proc/self/mountinfo` paths.
fn unescape_mountinfo_field(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let d0 = bytes[i + 1];
            let d1 = bytes[i + 2];
            let d2 = bytes[i + 3];
            if (b'0'..=b'7').contains(&d0)
                && (b'0'..=b'7').contains(&d1)
                && (b'0'..=b'7').contains(&d2)
            {
                let val = ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

struct MountEntry {
    dev: String,
    root: PathBuf,
    mount_point: PathBuf,
}

/// Parsed snapshot of `/proc/self/mountinfo` so callers evaluating many candidates parse it once.
pub struct MountTable {
    entries: Vec<MountEntry>,
}

impl MountTable {
    pub fn load() -> anyhow::Result<Self> {
        #[cfg(target_os = "linux")]
        {
            Self::load_from(Path::new("/proc/self/mountinfo"))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok(Self { entries: Vec::new() })
        }
    }

    fn load_from(mountinfo_path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(mountinfo_path).map_err(|e| {
            anyhow::anyhow!(
                "failed reading {} for mount overlap check: {e}",
                mountinfo_path.display()
            )
        })?;
        let mut entries = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let fields: Vec<&str> = trimmed.split_whitespace().collect();
            if fields.len() < 5 {
                continue;
            }
            let dev = fields[2].to_string();
            let root = PathBuf::from(unescape_mountinfo_field(fields[3]));
            let mount_point = PathBuf::from(unescape_mountinfo_field(fields[4]));
            entries.push(MountEntry {
                dev,
                root,
                mount_point,
            });
        }
        Ok(Self { entries })
    }

    pub fn overlapping_path(&self, dir: &Path) -> anyhow::Result<Vec<String>> {
        let canon_target = dir.canonicalize().map_err(|e| {
            anyhow::anyhow!(
                "failed canonicalizing '{}' for mountinfo overlap check: {e}",
                dir.display()
            )
        })?;
        Ok(self.overlapping_canon_path(&canon_target))
    }

    pub fn overlapping_canon_path(&self, canon_target: &Path) -> Vec<String> {
        // Locate the most-specific mount containing `canon_target` to compute its device & fs-relative path.
        let mut containing: Option<&MountEntry> = None;
        for entry in &self.entries {
            if canon_target.starts_with(&entry.mount_point) {
                let better = match containing {
                    None => true,
                    Some(prev) => entry.mount_point.as_os_str().len() > prev.mount_point.as_os_str().len(),
                };
                if better {
                    containing = Some(entry);
                }
            }
        }

        let target_fs_rel: Option<(String, PathBuf, PathBuf)> = containing.and_then(|c| {
            let suffix = canon_target.strip_prefix(&c.mount_point).ok()?;
            let fs_rel = if suffix.as_os_str().is_empty() {
                c.root.clone()
            } else {
                c.root.join(suffix)
            };
            Some((c.dev.clone(), fs_rel, c.mount_point.clone()))
        });

        let mut overlaps = Vec::new();
        for entry in &self.entries {
            // 1. Mount point is AT or INSIDE `canon_target` (nested mount or direct mount on worktree).
            if entry.mount_point.starts_with(canon_target) {
                overlaps.push(format!(
                    "mount_point={} (root={}, dev={})",
                    entry.mount_point.display(),
                    entry.root.display(),
                    entry.dev
                ));
                continue;
            }
            // 2. Bind mount exposing `canon_target` (or a subdirectory of it) elsewhere on the host.
            if let Some((ref target_dev, ref fs_rel, ref base_mp)) = target_fs_rel {
                if entry.dev == *target_dev
                    && entry.mount_point != *base_mp
                    && entry.root.starts_with(fs_rel)
                {
                    overlaps.push(format!(
                        "bind_mount={} (root={}, dev={})",
                        entry.mount_point.display(),
                        entry.root.display(),
                        entry.dev
                    ));
                }
            }
        }
        overlaps.sort();
        overlaps.dedup();
        overlaps
    }
}

/// Inspect `/proc/self/mountinfo` (fail-closed) for any mount overlapping `dir` (Review #179 `[I1]`):
/// - Any mount whose mount point is AT or INSIDE `dir` (e.g., nested tmpfs/overlay/bind mount), OR
/// - Any bind mount on the same `major:minor` device whose filesystem `<root>` is AT or INSIDE `dir`'s
///   filesystem-relative path (e.g., a worktree bind-mounted into a container or root namespace).
pub fn mounts_overlapping_path(dir: &Path) -> anyhow::Result<Vec<String>> {
    MountTable::load()?.overlapping_path(dir)
}

#[cfg(test)]
fn mounts_overlapping_path_in_mountinfo(
    mountinfo_path: &Path,
    dir: &Path,
) -> anyhow::Result<Vec<String>> {
    MountTable::load_from(mountinfo_path)?.overlapping_path(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pids_using_paths_strict_fails_closed_on_unreadable_same_uid_fd_and_skips_kthreads() {
        let tmp = tempfile::tempdir().unwrap();
        let fake_proc = tmp.path().join("proc");
        let target_dir = tmp.path().join("target-wt");
        std::fs::create_dir_all(&fake_proc).unwrap();
        std::fs::create_dir_all(&target_dir).unwrap();

        // 1. Kernel thread (empty cmdline + missing exe) -> skipped cleanly
        let kthread = fake_proc.join("999001");
        std::fs::create_dir_all(&kthread).unwrap();
        std::fs::write(kthread.join("cmdline"), b"").unwrap();
        let res_ok = pids_using_paths_strict_in_proc(&fake_proc, &[target_dir.clone()]).unwrap();
        assert!(res_ok.is_empty());

        // 2. Non-kthread same-UID process with unreadable `fd/` -> MUST fail closed!
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let bad_proc = fake_proc.join("999002");
            let bad_fd = bad_proc.join("fd");
            std::fs::create_dir_all(&bad_fd).unwrap();
            std::fs::write(bad_proc.join("cmdline"), b"sleep\060\0").unwrap();
            std::os::unix::fs::symlink("/tmp", bad_proc.join("cwd")).unwrap();
            std::os::unix::fs::symlink("/bin/sleep", bad_proc.join("exe")).unwrap();
            std::os::unix::fs::symlink("/", bad_proc.join("root")).unwrap();
            std::fs::set_permissions(&bad_fd, std::fs::Permissions::from_mode(0o000)).unwrap();

            let err = pids_using_paths_strict_in_proc(&fake_proc, &[target_dir.clone()]);
            // Restore permissions before asserting so TempDir cleanup succeeds cleanly
            std::fs::set_permissions(&bad_fd, std::fs::Permissions::from_mode(0o700)).unwrap();
            if unsafe { libc::geteuid() } != 0 {
                let msg = format!("{:#}", err.expect_err("unreadable same-UID fd dir must fail closed"));
                assert!(msg.contains("uncertain active-process inspection"), "msg={msg}");
            }
        }
    }

    /// #466: a same-UID process whose `/proc` entries refuse access for a moment (a child in the
    /// middle of `execve`) is looked at again; one that keeps refusing still fails the scan closed.
    #[test]
    fn test_item466_refused_proc_read_is_retried_then_fails_closed() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let fake_proc = tmp.path().join("proc");
        let target = tmp.path().join("target-wt");
        std::fs::create_dir_all(&target).unwrap();
        let pid_dir = fake_proc.join("999003");
        let fd_dir = pid_dir.join("fd");
        std::fs::create_dir_all(&fd_dir).unwrap();
        std::fs::write(pid_dir.join("cmdline"), b"git\0status\0").unwrap();
        std::os::unix::fs::symlink("/tmp", pid_dir.join("cwd")).unwrap();
        std::os::unix::fs::symlink("/usr/bin/git", pid_dir.join("exe")).unwrap();
        std::os::unix::fs::symlink("/", pid_dir.join("root")).unwrap();
        std::os::unix::fs::symlink(target.canonicalize().unwrap().join("f"), fd_dir.join("3")).unwrap();
        let lock = |mode| std::fs::set_permissions(&fd_dir, std::fs::Permissions::from_mode(mode)).unwrap();

        // Refused once, then readable: the scan goes on and finds the open file.
        lock(0o000);
        let mut waits = 0;
        let empty = ContainerMountMap::new();
        let found = scan_proc(&fake_proc, &[target.clone()], &empty, &mut |p| {
            waits += 1;
            assert_eq!(p, pid_dir.as_path());
            lock(0o700);
        })
        .unwrap();
        assert_eq!(waits, 1);
        assert_eq!(found.get(&target.canonicalize().unwrap()).map(|v| v.iter().map(|x| x.0).collect::<Vec<_>>()), Some(vec![999003]));

        // Refused every time: a bounded number of looks, then the scan fails closed as before.
        lock(0o000);
        let mut waits = 0;
        let err = scan_proc(&fake_proc, &[target.clone()], &empty, &mut |_| waits += 1);
        lock(0o700);
        let msg = format!("{:#}", err.expect_err("a process that keeps refusing must fail the scan closed"));
        assert!(msg.contains("uncertain active-process inspection") && msg.contains("999003"), "{msg}");
        assert_eq!(waits, DENIED_RETRIES);

        // Other errors are not retried.
        std::fs::remove_file(pid_dir.join("cmdline")).unwrap();
        std::fs::create_dir(pid_dir.join("cmdline")).unwrap();
        let mut waits = 0;
        assert!(scan_proc(&fake_proc, &[target.clone()], &empty, &mut |_| waits += 1).is_err());
        assert_eq!(waits, 0);
    }

    #[test]
    fn test_scan_proc_translates_container_broad_mount_fds_and_ignores_root_only() {
        let tmp = tempfile::tempdir().unwrap();
        let fake_proc = tmp.path().join("proc");
        let builds = tmp.path().join("builds");
        let active_dir = builds.join("active-staging");
        let sibling_dir = builds.join("unrelated-old");
        std::fs::create_dir_all(&fake_proc).unwrap();
        std::fs::create_dir_all(&active_dir).unwrap();
        std::fs::create_dir_all(&sibling_dir).unwrap();
        let builds_canon = builds.canonicalize().unwrap();
        let active_canon = active_dir.canonicalize().unwrap();
        let sibling_canon = sibling_dir.canonicalize().unwrap();

        let cid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let mut cmap = ContainerMountMap::new();
        cmap.insert(
            cid.to_string(),
            vec![(PathBuf::from("/opt/cuteafd-target"), builds_canon)],
        );

        // Container process with cwd at the broad mount root and an open fd inside active-staging.
        let pid_dir = fake_proc.join("999010");
        let fd_dir = pid_dir.join("fd");
        std::fs::create_dir_all(&fd_dir).unwrap();
        std::fs::write(pid_dir.join("cmdline"), b"python3\0export.py\0").unwrap();
        std::fs::write(
            pid_dir.join("cgroup"),
            format!("0::/system.slice/docker-{cid}.scope\n"),
        )
        .unwrap();
        std::os::unix::fs::symlink("/opt/cuteafd-target", pid_dir.join("cwd")).unwrap();
        std::os::unix::fs::symlink("/usr/bin/python3", pid_dir.join("exe")).unwrap();
        std::os::unix::fs::symlink("/", pid_dir.join("root")).unwrap();
        std::os::unix::fs::symlink("/opt/cuteafd-target/active-staging/work.bin", fd_dir.join("3")).unwrap();

        let found = scan_proc(&fake_proc, &[active_dir, sibling_dir], &cmap, &mut |_| {}).unwrap();
        assert!(found.contains_key(&active_canon), "active container subdir must be detected: {found:?}");
        assert!(!found.contains_key(&sibling_canon), "unrelated sibling must not be matched: {found:?}");
    }

    #[test]
    fn test_extract_docker_container_id_handles_dind_and_rejects_other_runtimes() {
        let outer = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let inner = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        assert_eq!(
            extract_docker_container_id(&format!("0::/system.slice/docker-{outer}.scope\n")),
            Some(outer.to_string())
        );
        assert_eq!(
            extract_docker_container_id(&format!("12:memory:/docker/{outer}\n")),
            Some(outer.to_string())
        );
        // Nested Docker-in-Docker must return the innermost (last) container ID.
        assert_eq!(
            extract_docker_container_id(&format!("12:memory:/docker/{outer}/docker/{inner}\n")),
            Some(inner.to_string())
        );
        assert_eq!(
            extract_docker_container_id(&format!(
                "0::/system.slice/docker-{outer}.scope/system.slice/docker-{inner}.scope\n"
            )),
            Some(inner.to_string())
        );
        assert_eq!(
            extract_docker_container_id(&format!(
                "0::/system.slice/docker-{outer}.scope/docker/{inner}\n"
            )),
            Some(inner.to_string())
        );
        // Non-Docker runtimes must not parse as Docker IDs (so callers fail closed).
        assert_eq!(
            extract_docker_container_id(&format!("0::/user.slice/user-1000.slice/libpod-{inner}.scope\n")),
            None
        );
        assert_eq!(
            extract_docker_container_id(&format!("0::/kubepods.slice/cri-containerd-{inner}.scope\n")),
            None
        );
    }

    #[test]
    fn test_scan_proc_fails_closed_on_unmapped_or_unreadable_cgroup_under_broad_dst() {
        let tmp = tempfile::tempdir().unwrap();
        let builds = tmp.path().join("builds");
        let work = tmp.path().join("work");
        let target_a = builds.join("slot-a");
        let target_b = builds.join("slot-b");
        let scratch_old = work.join("scratch/old");
        let outside = tmp.path().join("elsewhere");
        for d in [&target_a, &target_b, &scratch_old, &outside] {
            std::fs::create_dir_all(d).unwrap();
        }
        let builds_canon = builds.canonicalize().unwrap();
        let work_canon = work.canonicalize().unwrap();
        let target_a_canon = target_a.canonicalize().unwrap();
        let target_b_canon = target_b.canonicalize().unwrap();
        let scratch_canon = scratch_old.canonicalize().unwrap();
        let outside_canon = outside.canonicalize().unwrap();

        let known_cid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let narrow_cid = "1111111111111111111111111111111111111111111111111111111111111111";
        let inner_cid = "2222222222222222222222222222222222222222222222222222222222222222";
        let mut cmap = ContainerMountMap::new();
        cmap.insert(
            known_cid.to_string(),
            vec![
                (PathBuf::from("/opt/cuteafd-target"), builds_canon.clone()),
                (work_canon.clone(), work_canon.clone()),
            ],
        );
        cmap.insert(narrow_cid.to_string(), Vec::new());

        let make_proc_case = |label: &str, cgroup: Option<&str>, fd_target: &str, mnt_ns: Option<&str>| {
            let fake_proc = tmp.path().join(format!("proc-{label}"));
            let pid_dir = fake_proc.join("999020");
            let fd_dir = pid_dir.join("fd");
            std::fs::create_dir_all(&fd_dir).unwrap();
            std::fs::write(pid_dir.join("cmdline"), b"python3\0worker.py\0").unwrap();
            if let Some(cg) = cgroup {
                std::fs::write(pid_dir.join("cgroup"), cg).unwrap();
            }
            if let Some(ns) = mnt_ns {
                std::fs::create_dir_all(fake_proc.join("self/ns")).unwrap();
                std::os::unix::fs::symlink("mnt:[4026531840]", fake_proc.join("self/ns/mnt")).unwrap();
                std::fs::create_dir_all(pid_dir.join("ns")).unwrap();
                std::os::unix::fs::symlink(ns, pid_dir.join("ns/mnt")).unwrap();
            }
            std::os::unix::fs::symlink("/tmp", pid_dir.join("cwd")).unwrap();
            std::os::unix::fs::symlink("/usr/bin/python3", pid_dir.join("exe")).unwrap();
            std::os::unix::fs::symlink("/", pid_dir.join("root")).unwrap();
            std::os::unix::fs::symlink(fd_target, fd_dir.join("3")).unwrap();
            fake_proc
        };

        let all_targets = vec![
            target_a.clone(),
            target_b.clone(),
            scratch_old.clone(),
            outside.clone(),
        ];

        // (a) Podman `libpod-<id>.scope` accessing `/opt/cuteafd-target/...` -> fails closed for all
        // candidates under `builds` (host source of `/opt/cuteafd-target`), not `work` or `outside`.
        let proc_podman = make_proc_case(
            "podman",
            Some(&format!("0::/user.slice/user-1000.slice/libpod-{inner_cid}.scope\n")),
            "/opt/cuteafd-target/slot-a/work.bin",
            Some("mnt:[4026539999]"),
        );
        let found = scan_proc(&proc_podman, &all_targets, &cmap, &mut |_| {}).unwrap();
        assert!(found.contains_key(&target_a_canon), "libpod must protect slot-a: {found:?}");
        assert!(found.contains_key(&target_b_canon), "libpod must fail closed on sibling slot-b: {found:?}");
        assert!(!found.contains_key(&scratch_canon), "unrelated broad root must stay untouched: {found:?}");
        assert!(!found.contains_key(&outside_canon), "outside dir must stay untouched: {found:?}");

        // (b) Containerd `cri-containerd-<id>.scope` -> fails closed.
        let proc_ctrd = make_proc_case(
            "containerd",
            Some(&format!("0::/kubepods.slice/cri-containerd-{inner_cid}.scope\n")),
            "/opt/cuteafd-target/other",
            Some("mnt:[4026539998]"),
        );
        let found = scan_proc(&proc_ctrd, &all_targets, &cmap, &mut |_| {}).unwrap();
        assert!(found.contains_key(&target_a_canon) && found.contains_key(&target_b_canon), "{found:?}");

        // (c) Unreadable / missing cgroup -> fails closed.
        let proc_missing_cg = make_proc_case(
            "missing-cg",
            None,
            "/opt/cuteafd-target/slot-a/work.bin",
            None,
        );
        let found = scan_proc(&proc_missing_cg, &all_targets, &cmap, &mut |_| {}).unwrap();
        assert!(found.contains_key(&target_a_canon) && found.contains_key(&target_b_canon), "{found:?}");

        #[cfg(unix)]
        if unsafe { libc::geteuid() } != 0 {
            use std::os::unix::fs::PermissionsExt;
            let proc_unreadable_cg = make_proc_case(
                "unreadable-cg",
                Some(&format!("0::/system.slice/docker-{known_cid}.scope\n")),
                "/opt/cuteafd-target/slot-a/work.bin",
                Some("mnt:[4026539997]"),
            );
            let cg_path = proc_unreadable_cg.join("999020/cgroup");
            std::fs::set_permissions(&cg_path, std::fs::Permissions::from_mode(0o000)).unwrap();
            let found = scan_proc(&proc_unreadable_cg, &all_targets, &cmap, &mut |_| {}).unwrap();
            std::fs::set_permissions(&cg_path, std::fs::Permissions::from_mode(0o600)).unwrap();
            assert!(
                found.contains_key(&target_a_canon) && found.contains_key(&target_b_canon),
                "unreadable cgroup must fail closed: {found:?}"
            );
        }

        // (d) Nested DinD `/docker/<outer>/docker/<inner>`: `<outer>` is known, `<inner>` is NOT ->
        // extracts `<inner>`, does NOT use `<outer>`'s mounts, fails closed across `builds`.
        let proc_dind = make_proc_case(
            "dind",
            Some(&format!("12:memory:/docker/{known_cid}/docker/{inner_cid}\n")),
            "/opt/cuteafd-target/slot-a/work.bin",
            Some("mnt:[4026539996]"),
        );
        let found = scan_proc(&proc_dind, &all_targets, &cmap, &mut |_| {}).unwrap();
        assert!(
            found.contains_key(&target_a_canon) && found.contains_key(&target_b_canon),
            "unknown inner DinD container must fail closed, not map via outer: {found:?}"
        );

        // (d2) Nested DinD where `<inner>` IS known with its own mount -> translates via `<inner>`
        // (`work`), NOT `<outer>` (`builds`).
        let mut cmap_dind_known = cmap.clone();
        cmap_dind_known.insert(
            inner_cid.to_string(),
            vec![(PathBuf::from("/opt/cuteafd-target"), work_canon.clone())],
        );
        let proc_dind_known = make_proc_case(
            "dind-known",
            Some(&format!("12:memory:/docker/{known_cid}/docker/{inner_cid}\n")),
            "/opt/cuteafd-target/scratch/old/file.tmp",
            Some("mnt:[4026539994]"),
        );
        let found = scan_proc(&proc_dind_known, &all_targets, &cmap_dind_known, &mut |_| {}).unwrap();
        assert!(found.contains_key(&scratch_canon), "known inner DinD container must translate via inner mount: {found:?}");
        assert!(
            !found.contains_key(&target_a_canon) && !found.contains_key(&target_b_canon),
            "known inner DinD container must NOT map via outer mount: {found:?}"
        );

        // (e) Known narrow-only snapshot container (`narrow_cid -> []`) accessing `/opt/cuteafd-target/...`
        // does NOT spuriously blanket-block `builds` (its own narrow mounts are checked via Docker inspect).
        let proc_known_narrow = make_proc_case(
            "known-narrow",
            Some(&format!("0::/system.slice/docker-{narrow_cid}.scope\n")),
            "/opt/cuteafd-target/debug/deps/foo.rlib",
            Some("mnt:[4026539995]"),
        );
        let found = scan_proc(&proc_known_narrow, &all_targets, &cmap, &mut |_| {}).unwrap();
        assert!(found.is_empty(), "known narrow container must not trigger unmapped fail-closed: {found:?}");

        // (f) Host process in the same mount namespace opening `<work>/swarm.log` (when `<work> -> <work>`
        // is a known broad mount) does NOT spuriously mark `<work>/scratch/old` as used.
        let proc_host = make_proc_case(
            "host-proc",
            Some("0::/user.slice/user-1000.slice/session-1.scope\n"),
            &work_canon.join("swarm.log").display().to_string(),
            Some("mnt:[4026531840]"),
        );
        let found = scan_proc(&proc_host, &all_targets, &cmap, &mut |_| {}).unwrap();
        assert!(found.is_empty(), "same-mount-ns host process must not fail-closed on work/scratch: {found:?}");
    }

    #[test]
    fn test_mounts_overlapping_path_detects_nested_and_bind_mounts_and_ignores_parent_fs() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("my-wt");
        std::fs::create_dir_all(&target).unwrap();
        let canon = target.canonicalize().unwrap();
        let canon_str = canon.display().to_string();
        let mountinfo = tmp.path().join("mountinfo");

        // 1. Only parent `/` mount -> no overlap
        std::fs::write(
            &mountinfo,
            "21 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw\n",
        )
        .unwrap();
        assert!(mounts_overlapping_path_in_mountinfo(&mountinfo, &target)
            .unwrap()
            .is_empty());

        // 2. Nested mount inside target (with octal-escaped space) -> detected!
        let escaped_nested = format!("{canon_str}/sub\\040mnt");
        std::fs::write(
            &mountinfo,
            format!(
                "21 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw\n\
                 99 21 0:45 / {escaped_nested} rw,nosuid - tmpfs tmpfs rw\n"
            ),
        )
        .unwrap();
        let ov_nested = mounts_overlapping_path_in_mountinfo(&mountinfo, &target).unwrap();
        assert_eq!(ov_nested.len(), 1, "expected nested mount overlap: {ov_nested:?}");
        assert!(ov_nested[0].contains("sub mnt"), "got {:?}", ov_nested);

        // 3. Bind mount exposing target (or subdir) elsewhere on the host -> detected!
        std::fs::write(
            &mountinfo,
            format!(
                "21 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw\n\
                 100 21 259:2 {canon_str}/sub /var/lib/docker/overlay2/wt rw - ext4 /dev/nvme0n1p2 rw\n"
            ),
        )
        .unwrap();
        let ov_bind = mounts_overlapping_path_in_mountinfo(&mountinfo, &target).unwrap();
        assert_eq!(ov_bind.len(), 1, "expected bind mount overlap: {ov_bind:?}");
        assert!(ov_bind[0].contains("bind_mount=/var/lib/docker/overlay2/wt"), "got {:?}", ov_bind);

        // 4. Missing/unreadable mountinfo -> fails closed!
        assert!(mounts_overlapping_path_in_mountinfo(&tmp.path().join("no-such-mountinfo"), &target).is_err());
    }
}

pub fn signal_process_group(pgid: i32, sig: i32) {
    if pgid > 1 {
        unsafe {
            libc::killpg(pgid, sig);
        }
    }
}

pub fn signal_pid(pid: i32, sig: i32) {
    if pid > 1 {
        unsafe {
            libc::kill(pid, sig);
        }
    }
}

/// True iff at least one process currently belongs to process group `pgid` (returns false on `ESRCH`).
pub fn process_group_exists(pgid: i32) -> bool {
    if pgid <= 1 {
        return false;
    }
    let rc = unsafe { libc::kill(-pgid, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// True iff at least one live (non-zombie) process currently belongs to process group `pgid`.
/// Fast-paths `ESRCH` via `kill(-pgid, 0)` without scanning `/proc`; fails closed on `EPERM`.
pub fn pgid_has_live_processes(pgid: i32) -> bool {
    if pgid <= 1 {
        return false;
    }
    let rc = unsafe { libc::kill(-pgid, 0) };
    if rc != 0 {
        return std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
    }
    !live_procs_in_pgid(pgid as i64).is_empty()
}

pub fn set_nice(increment: i32) {
    unsafe {
        libc::nice(increment);
    }
}
