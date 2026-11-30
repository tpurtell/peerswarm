use std::path::{Path, PathBuf};
use std::process::Command;

/// Resolve the `.git` directory strictly for THIS crate's own `manifest_dir` (handling normal
/// checkouts, linked worktrees, and submodules where `manifest_dir/.git` is a `gitdir:` file).
/// Never climbs into enclosing parent repositories (NIT 5): an unpacked `git archive` inside another
/// repository has no local `.git` and cleanly reports `"unknown"`.
fn resolve_local_git_dir(manifest_dir: &Path) -> Option<PathBuf> {
    let dot_git = manifest_dir.join(".git");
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
                    manifest_dir.join(rel)
                });
            }
        }
    }
    None
}

fn emit_git_rerun_hints(manifest_dir: &Path) {
    let Some(git_dir) = resolve_local_git_dir(manifest_dir) else {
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
            } else if let Some(parent) = direct_ref.parent() {
                // Watch parent ref dir so creating a new loose ref for a previously packed ref rebuilds (NIT 5).
                if parent.exists() {
                    println!("cargo:rerun-if-changed={}", parent.display());
                }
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
                } else if let Some(parent) = common_ref.parent() {
                    if parent.exists() {
                        println!("cargo:rerun-if-changed={}", parent.display());
                    }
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

    // Only query git when the crate's own `manifest_dir` has a `.git` dir/file.
    // Unpacked source archives (even inside another git repo) cleanly report `"unknown"`.
    let sha = if let Some(git_dir) = resolve_local_git_dir(&manifest_dir) {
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
