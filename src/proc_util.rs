use std::collections::HashSet;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct ProcStat {
    pub pid: i64,
    pub ppid: i64,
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
    // After `)`: field 0 = state, 1 = ppid, ..., 19 = starttime (22nd overall field)
    let state = fields.first()?.chars().next()?;
    let ppid = fields.get(1)?.parse::<i64>().ok()?;
    let start_ticks = fields.get(19)?.parse::<i64>().ok()?;
    Some(ProcStat {
        pid,
        ppid,
        state,
        start_ticks,
        comm,
    })
}

pub fn current_pid_and_ticks() -> (i64, i64) {
    let pid = std::process::id() as i64;
    let ticks = read_proc_stat(pid).map(|s| s.start_ticks).unwrap_or(0);
    (pid, ticks)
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

/// Fail-closed single-pass `/proc` scan mapping each target directory to active `(pid, comm)` users.
pub fn pids_using_paths_strict(
    dirs: &[std::path::PathBuf],
) -> anyhow::Result<std::collections::HashMap<std::path::PathBuf, Vec<(i64, String)>>> {
    pids_using_paths_strict_in_proc(Path::new("/proc"), dirs)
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
/// Ordinary unprivileged same-UID processes return `false` and therefore fail closed on `EACCES`.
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
        if let Ok(m) = std::fs::symlink_metadata(entry_path) {
            if m.uid() == 0 {
                return true;
            }
        }
        if let Ok(m) = std::fs::symlink_metadata(proc_dir.join("fd")) {
            if m.uid() == 0 {
                return true;
            }
        }
    }
    has_nonzero_capabilities(proc_dir)
}

/// Fail-closed `/proc` scanner parameterized by `proc_root` for deterministic unit testing
/// (Review #176 I1): distinguishes vanished processes (`ENOENT`/`ESRCH`), zombies, kernel
/// threads (empty `cmdline` + `ENOENT` `exe`), and expected kernel `ptrace_may_access` EACCES
/// from genuine inspection uncertainty (failing closed on unreadable ordinary same-UID processes
/// or unexpected I/O errors).
fn pids_using_paths_strict_in_proc(
    proc_root: &Path,
    dirs: &[std::path::PathBuf],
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
        let proc_meta = match std::fs::symlink_metadata(&proc_dir) {
            Ok(m) => m,
            Err(e) if is_vanished_proc_err(&e) => continue,
            Err(e) => {
                anyhow::bail!("failed inspecting {}: {e}", proc_dir.display());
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
            Err(e) if is_vanished_proc_err(&e) => continue,
            Err(e)
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &proc_dir.join("cmdline"), my_uid) =>
            {
                None
            }
            Err(e) => {
                anyhow::bail!("failed reading {}/cmdline: {e}", proc_dir.display());
            }
        };
        let is_empty_cmdline = cmdline_bytes.as_deref().map(|b| b.is_empty()).unwrap_or(false);
        if is_empty_cmdline {
            // Kernel threads (and zombies) have empty cmdline and missing/ENOENT exe.
            match std::fs::read_link(proc_dir.join("exe")) {
                Err(e) if is_vanished_proc_err(&e) => continue,
                Err(e)
                    if e.kind() == std::io::ErrorKind::PermissionDenied
                        && is_kernel_ptrace_restricted(&proc_dir, proc_uid, &proc_dir.join("exe"), my_uid) =>
                {
                    continue
                }
                _ => {}
            }
            if is_zombie_or_vanished(&proc_dir) {
                continue;
            }
        }

        let mut matched: HashSet<usize> = HashSet::new();
        let mut saw_ptrace_eacces = false;

        for link_name in ["cwd", "exe", "root"] {
            let link_path = proc_dir.join(link_name);
            match std::fs::read_link(&link_path) {
                Ok(link_target) => {
                    for (i, t) in targets.iter().enumerate() {
                        if !matched.contains(&i) && link_target.starts_with(t) {
                            matched.insert(i);
                        }
                    }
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
                    anyhow::bail!(
                        "uncertain active-process inspection: failed reading {} (pid={pid}, uid={proc_uid}): {e}",
                        link_path.display()
                    );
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
                                anyhow::bail!(
                                    "uncertain active-process inspection: failed iterating {} (pid={pid}): {e}",
                                    fd_dir.display()
                                );
                            }
                        };
                        match std::fs::read_link(fd.path()) {
                            Ok(link) => {
                                for (i, t) in targets.iter().enumerate() {
                                    if !matched.contains(&i) && link.starts_with(t) {
                                        matched.insert(i);
                                    }
                                }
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
                                anyhow::bail!(
                                    "uncertain active-process inspection: failed reading fd {} (pid={pid}): {e}",
                                    fd.path().display()
                                );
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
                    anyhow::bail!(
                        "uncertain active-process inspection: failed reading {} (pid={pid}, uid={proc_uid}): {e}",
                        fd_dir.display()
                    );
                }
            }
        }

        // Fallback safety for kernel-ptrace-restricted daemons: if cmdline directly references a
        // target path, treat it as active rather than silently ignoring it.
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
            }
        }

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
}

pub fn signal_process_group(pgid: i32, sig: i32) {
    if pgid > 0 {
        unsafe {
            libc::killpg(pgid, sig);
        }
    }
}

pub fn set_nice(increment: i32) {
    unsafe {
        libc::nice(increment);
    }
}
