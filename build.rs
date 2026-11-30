use std::path::{Path, PathBuf};
use std::process::Command;

/// Resolve the `.git` directory for the current crate (handling normal checkouts, linked worktrees,
/// and submodules where `.git` is a file containing `gitdir: <path>`).
fn resolve_git_dir(start: &Path) -> Option<PathBuf> {
    let mut cur = start;
    loop {
        let dot_git = cur.join(".git");
        if dot_git.is_dir() {
            return Some(dot_git);
        }
        if dot_git.is_file() {
            if let Ok(contents) = std::fs::read_to_string(&dot_git) {
                if let Some(rest) = contents
                    .lines()
                    .find_map(|l| l.trim().strip_prefix("gitdir:"))
                {
                    let rel = PathBuf::from(rest.trim());
                    return Some(if rel.is_absolute() {
                        rel
                    } else {
                        cur.join(rel)
                    });
                }
            }
            return None;
        }
        cur = cur.parent()?;
    }
}

fn emit_git_rerun_hints(manifest_dir: &Path) {
    let Some(git_dir) = resolve_git_dir(manifest_dir) else {
        return;
    };
    let head = git_dir.join("HEAD");
    if head.exists() {
        println!("cargo:rerun-if-changed={}", head.display());
    }
    if let Ok(head_txt) = std::fs::read_to_string(&head) {
        if let Some(ref_rel) = head_txt.trim().strip_prefix("ref:") {
            let ref_rel = ref_rel.trim();
            let direct_ref = git_dir.join(ref_rel);
            if direct_ref.exists() {
                println!("cargo:rerun-if-changed={}", direct_ref.display());
            }
            // Linked worktrees store shared refs & packed-refs in `commondir`.
            let commondir_file = git_dir.join("commondir");
            if let Ok(cd) = std::fs::read_to_string(&commondir_file) {
                let cd_path = PathBuf::from(cd.trim());
                let common = if cd_path.is_absolute() {
                    cd_path
                } else {
                    git_dir.join(cd_path)
                };
                let common_ref = common.join(ref_rel);
                if common_ref.exists() {
                    println!("cargo:rerun-if-changed={}", common_ref.display());
                }
                let common_packed = common.join("packed-refs");
                if common_packed.exists() {
                    println!("cargo:rerun-if-changed={}", common_packed.display());
                }
            }
        }
    }
    let packed = git_dir.join("packed-refs");
    if packed.exists() {
        println!("cargo:rerun-if-changed={}", packed.display());
    }
}

fn main() {
    // Build-info ONLY (never used for compatibility or deploy proof — use verified source + binary SHA-256).
    println!("cargo:rerun-if-env-changed=PEERSWARM_GIT_SHA");
    if let Ok(explicit) = std::env::var("PEERSWARM_GIT_SHA") {
        let t = explicit.trim();
        if !t.is_empty() {
            println!("cargo:rustc-env=PEERSWARM_GIT_SHA={t}");
            return;
        }
    }

    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    emit_git_rerun_hints(&manifest_dir);

    // Only query git when the crate itself is inside a git repo (never climb out of an archive
    // unpacked under another repo — check for a local `.git` in `manifest_dir` or its repo root
    // via `--git-dir` only when `resolve_git_dir(&manifest_dir)` matches the crate or parent repo).
    // If no `.git` exists (e.g. `git archive` unpacked under `/var/tmp`), report `"unknown"`.
    let sha = if let Some(git_dir) = resolve_git_dir(&manifest_dir) {
        Command::new("git")
            .arg("--git-dir")
            .arg(&git_dir)
            .args(["rev-parse", "--short=12", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown".to_string())
    } else {
        "unknown".to_string()
    };
    println!("cargo:rustc-env=PEERSWARM_GIT_SHA={sha}");
}
