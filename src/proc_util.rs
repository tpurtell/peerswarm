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
    let entries = std::fs::read_dir("/proc")
        .map_err(|e| anyhow::anyhow!("failed reading /proc for active-process scan: {e}"))?;
    for entry_res in entries {
        let entry = entry_res
            .map_err(|e| anyhow::anyhow!("error iterating /proc directory: {e}"))?;
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i64>() else {
            continue;
        };
        if pid == my_pid {
            continue;
        }
        let proc_dir = entry.path();
        let mut matched: HashSet<usize> = HashSet::new();
        for link_name in ["cwd", "exe", "root"] {
            if let Ok(link_target) = std::fs::read_link(proc_dir.join(link_name)) {
                for (i, t) in targets.iter().enumerate() {
                    if !matched.contains(&i) && link_target.starts_with(t) {
                        matched.insert(i);
                    }
                }
            }
        }
        if matched.len() < targets.len() {
            if let Ok(fds) = std::fs::read_dir(proc_dir.join("fd")) {
                for fd in fds.flatten() {
                    if let Ok(link) = std::fs::read_link(fd.path()) {
                        for (i, t) in targets.iter().enumerate() {
                            if !matched.contains(&i) && link.starts_with(t) {
                                matched.insert(i);
                            }
                        }
                        if matched.len() == targets.len() {
                            break;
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
